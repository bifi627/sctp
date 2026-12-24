// SPDX-FileCopyrightText: 2026 The Pion community <https://pion.ly>
// SPDX-License-Identifier: MIT

//go:build !js

package sctp

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A delayed reset response must keep subsequent requests queued; otherwise
// reordering causes a bad RSN response and permanently loses stream closure.
func TestStreamResetsWaitForAcknowledgement(t *testing.T) {
	assoc := createTestAssociation(t, Config{})
	assoc.setState(established)
	defer assoc.tReconfig.stop()
	gather := func() [][]byte {
		assoc.lock.Lock()
		defer assoc.lock.Unlock()
		budget := int64(1 << 30)
		consumed := false

		return assoc.gatherOutboundDataAndReconfigPackets(nil, &budget, &consumed)
	}
	respond := func(rsn uint32, result reconfigResult) {
		assoc.lock.Lock()
		_, err := assoc.handleReconfigParam(&paramReconfigResponse{
			reconfigResponseSequenceNumber: rsn,
			result:                         result,
		})
		assoc.lock.Unlock()
		require.NoError(t, err)
	}
	require.NoError(t, assoc.sendResetRequest(1))
	require.Len(t, gather(), 1)
	var first uint32
	for rsn := range assoc.reconfigs {
		first = rsn
	}
	for _, id := range []uint16{3, 5, 7} {
		require.NoError(t, assoc.sendResetRequest(id))
	}
	require.Empty(t, gather(), "later resets must wait for the first response")
	require.Len(t, assoc.reconfigs, 1)
	respond(first, reconfigResultInProgress)
	require.Empty(t, gather(), "in-progress is not completion")
	assoc.willRetransmitReconfig = true
	require.Len(t, gather(), 1, "retransmit only the outstanding request")
	respond(first, reconfigResultSuccessPerformed)
	require.Len(t, gather(), 1)
	require.Len(t, assoc.reconfigs, 1)
	next, ok := assoc.reconfigs[first+1].paramA.(*paramOutgoingResetRequest)
	require.True(t, ok)
	require.Equal(t, []uint16{3, 5, 7}, next.streamIdentifiers)
}

func TestStreamResetBatchFitsMTU(t *testing.T) {
	assoc := createTestAssociation(t, Config{})
	assoc.setState(established)
	defer assoc.tReconfig.stop()
	for id := range uint16(2048) {
		require.NoError(t, assoc.sendResetRequest(id))
	}
	total := 0
	for total < 2048 {
		assoc.lock.Lock()
		budget := int64(1 << 30)
		consumed := false
		packets := assoc.gatherOutboundDataAndReconfigPackets(nil, &budget, &consumed)
		assoc.lock.Unlock()
		require.Len(t, packets, 1)
		require.LessOrEqual(t, len(packets[0]), int(assoc.MTU()))
		require.Len(t, assoc.reconfigs, 1)
		for rsn, request := range assoc.reconfigs {
			resetRequest, ok := request.paramA.(*paramOutgoingResetRequest)
			require.True(t, ok)
			total += len(resetRequest.streamIdentifiers)
			assoc.lock.Lock()
			_, err := assoc.handleReconfigParam(&paramReconfigResponse{
				reconfigResponseSequenceNumber: rsn,
				result:                         reconfigResultSuccessPerformed,
			})
			assoc.lock.Unlock()
			require.NoError(t, err)
		}
	}
	require.Equal(t, 2048, total)
}

func TestPendingStreamResetsDiscardedOnPeerRestart(t *testing.T) {
	assoc := newRackTestAssoc(t)
	t.Cleanup(func() {
		assoc.closeAllTimers()
		assoc.closeWriteLoopOnce.Do(func() { close(assoc.closeWriteLoopCh) })
	})
	assoc.lock.Lock()
	defer assoc.lock.Unlock()

	assoc.pendingStreamResets = []uint16{7}
	require.NoError(t, assoc.restartAssociation(restartCookie{LocalTag: 2, LocalTSN: 200},
		&chunkInitCommon{initiateTag: 3, initialTSN: 500}, nil))
	require.Empty(t, assoc.pendingStreamResets, "old resets must not close streams in the restarted association")
}

// The peer answered the first request, but the answer was lost: it has already
// reused the stream ID when the answer to the retransmission arrives.
func TestStreamResetResponseKeepsReusedStream(t *testing.T) {
	assoc := createTestAssociation(t, Config{})
	assoc.setState(established)
	defer assoc.tReconfig.stop()

	assoc.lock.Lock()
	defer assoc.lock.Unlock()
	budget, consumed := int64(1<<30), false
	reset := func(old *Stream) uint32 {
		if old != nil {
			assoc.streams[1] = old
		}
		assoc.pendingStreamResets = []uint16{1}
		require.Len(t, assoc.gatherOutboundDataAndReconfigPackets(nil, &budget, &consumed), 1)
		require.Len(t, assoc.reconfigs, 1)
		for rsn := range assoc.reconfigs {
			return rsn
		}

		return 0
	}
	respond := func(rsn uint32) {
		_, err := assoc.handleReconfigParam(&paramReconfigResponse{
			reconfigResponseSequenceNumber: rsn,
			result:                         reconfigResultSuccessPerformed,
		})
		require.NoError(t, err)
	}

	rsn := reset(nil) // the peer closed first, so the stream is already gone
	reused := assoc.createStream(1, false)
	reused.sequenceNumber = 3
	respond(rsn)
	require.Equal(t, uint16(3), reused.sequenceNumber, "another stream's response must not touch it")

	respond(reset(reused))
	require.Zero(t, reused.sequenceNumber, "its own response resets it")
}

// A peer that cached "In progress" for a sequence number answers it that way forever.
func TestStreamResetStuckInProgressGetsNewNumber(t *testing.T) {
	assoc := createTestAssociation(t, Config{})
	assoc.setState(established)
	defer assoc.tReconfig.stop()

	assoc.lock.Lock()
	defer assoc.lock.Unlock()
	budget, consumed := int64(1<<30), false
	gather := func() uint32 {
		require.Len(t, assoc.gatherOutboundDataAndReconfigPackets(nil, &budget, &consumed), 1)
		require.Len(t, assoc.reconfigs, 1)
		for rsn := range assoc.reconfigs {
			return rsn
		}

		return 0
	}
	inProgress := func(rsn uint32) {
		_, err := assoc.handleReconfigParam(&paramReconfigResponse{
			reconfigResponseSequenceNumber: rsn,
			result:                         reconfigResultInProgress,
		})
		require.NoError(t, err)
	}

	assoc.cumulativeTSNAckPoint = assoc.myNextTSN - 2 // the last chunk is not acknowledged
	assoc.pendingStreamResets = []uint16{1}
	first := gather()
	inProgress(first)
	require.False(t, assoc.willRetransmitReconfig, "the timer sends it again")
	assoc.willRetransmitReconfig = true
	require.Equal(t, first, gather())
	inProgress(first)
	require.False(t, assoc.willRetransmitReconfig, "sent before the data was acknowledged")

	assoc.cumulativeTSNAckPoint = assoc.myNextTSN - 1
	assoc.willRetransmitReconfig = true
	require.Equal(t, first, gather())
	inProgress(first)
	require.True(t, assoc.willRetransmitReconfig)
	next := gather()
	require.Equal(t, first+1, next)
	request, ok := assoc.reconfigs[next].paramA.(*paramOutgoingResetRequest)
	require.True(t, ok)
	require.Equal(t, []uint16{1}, request.streamIdentifiers)
}
