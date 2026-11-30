// Copyright 2026 The go-ethereum Authors
// This file is part of the go-ethereum library.
//
// The go-ethereum library is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// The go-ethereum library is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with the go-ethereum library. If not, see <http://www.gnu.org/licenses/>.

package eth

import (
	"strings"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/p2p"
	"github.com/ethereum/go-ethereum/p2p/enode"
)

// TestBufferReceiptsOversizedIncompleteRejects ensures a malicious eth/70 peer
// cannot panic the node by returning more incomplete receipt lists than requested.
func TestBufferReceiptsOversizedIncompleteRejects(t *testing.T) {
	peer := NewPeer(ETH70, p2p.NewPeer(enode.ID{}, "peer", nil), nil, nil, nil)
	defer peer.Close()

	reqID := uint64(1)
	peer.receiptBuffer[reqID] = &receiptRequest{
		request:    []common.Hash{{1}, {2}},
		gasUsed:    []uint64{21000, 42000},
		timestamps: []uint64{1, 2},
	}

	lists := make([]*ReceiptList, 5)
	for i := range lists {
		lists[i] = NewReceiptList(nil)
	}

	err := peer.bufferReceipts(reqID, lists, true, nil)
	if err == nil {
		t.Fatal("expected error for oversized incomplete receipt response")
	}
	if !strings.Contains(err.Error(), "exceeds requested block count") {
		t.Fatalf("unexpected error: %v", err)
	}
	if _, ok := peer.receiptBuffer[reqID]; ok {
		t.Fatal("expected receipt buffer entry to be cleared")
	}
}

// TestBufferReceiptsSecondRoundExtraListRejects covers the multi-round case:
// first incomplete response fills the buffer to the request length; a second
// response with more than one list must be rejected instead of panicking.
func TestBufferReceiptsSecondRoundExtraListRejects(t *testing.T) {
	peer := NewPeer(ETH70, p2p.NewPeer(enode.ID{}, "peer", nil), nil, nil, nil)
	defer peer.Close()

	reqID := uint64(2)
	peer.receiptBuffer[reqID] = &receiptRequest{
		request:    []common.Hash{{1}, {2}},
		gasUsed:    []uint64{21000, 42000},
		timestamps: []uint64{1, 2},
		list:       []*ReceiptList{NewReceiptList(nil), NewReceiptList(nil)},
	}

	lists := []*ReceiptList{NewReceiptList(nil), NewReceiptList(nil)}
	err := peer.bufferReceipts(reqID, lists, true, nil)
	if err == nil {
		t.Fatal("expected error on second-round extra receipt list")
	}
	if !strings.Contains(err.Error(), "exceeds requested block count") {
		t.Fatalf("unexpected error: %v", err)
	}
}
