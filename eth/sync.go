// Copyright 2015 The go-ethereum Authors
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
	"errors"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/txpool"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/eth/ethconfig"
	ethproto "github.com/ethereum/go-ethereum/eth/protocols/eth"
	"github.com/ethereum/go-ethereum/log"
)

const (
	forceSyncCycle = 10 * time.Second
	syncBatchSize  = 64
	requestTimeout = 5 * time.Second
)

// syncTransactions starts sending all currently pending transactions to the given peer.
func (h *handler) syncTransactions(p *ethproto.Peer) {
	var hashes []common.Hash
	pending, _ := h.txpool.Pending(txpool.PendingFilter{BlobTxs: false})
	for _, batch := range pending {
		for _, tx := range batch {
			hashes = append(hashes, tx.Hash)
		}
	}
	if len(hashes) == 0 {
		return
	}
	p.AsyncSendPooledTransactionHashes(hashes)
}

type chainSyncer struct {
	handler     *handler
	force       *time.Timer
	peerEventCh chan struct{}
	doneCh      chan error
}

type chainSyncOp struct {
	peer         *ethproto.Peer
	latestHash   common.Hash
	latestNumber uint64
}

func newChainSyncer(handler *handler) *chainSyncer {
	return &chainSyncer{
		handler:     handler,
		peerEventCh: make(chan struct{}, 1),
	}
}

func (cs *chainSyncer) handlePeerEvent() bool {
	select {
	case cs.peerEventCh <- struct{}{}:
		return true
	case <-cs.handler.quitSync:
		return false
	default:
		return true
	}
}

func (cs *chainSyncer) loop() {
	defer cs.handler.wg.Done()

	cs.force = time.NewTimer(forceSyncCycle)
	defer cs.force.Stop()

	for {
		if op := cs.nextSyncOp(); op != nil {
			cs.startSync(op)
		}
		select {
		case <-cs.peerEventCh:
		case <-cs.force.C:
		case err := <-cs.doneCh:
			cs.doneCh = nil
			cs.force.Reset(forceSyncCycle)
			if err != nil {
				log.Debug("Legacy clique sync cycle failed", "err", err)
			}
		case <-cs.handler.quitSync:
			if cs.doneCh != nil {
				<-cs.doneCh
			}
			return
		}
	}
}

func (cs *chainSyncer) nextSyncOp() *chainSyncOp {
	if cs.doneCh != nil {
		return nil
	}
	if cs.handler.downloader.ConfigSyncMode() != ethconfig.FullSync {
		return nil
	}
	peer := cs.handler.peers.peerWithHighestBlock()
	if peer == nil {
		return nil
	}
	br := peer.BlockRange()
	if br == nil {
		return nil
	}
	head := cs.handler.chain.CurrentHeader()
	if br.LatestBlock <= head.Number.Uint64() {
		return nil
	}
	return &chainSyncOp{
		peer:         peer,
		latestHash:   br.LatestBlockHash,
		latestNumber: br.LatestBlock,
	}
}

func (cs *chainSyncer) startSync(op *chainSyncOp) {
	cs.doneCh = make(chan error, 1)
	go func() { cs.doneCh <- cs.handler.syncToPeer(op) }()
}

func (h *handler) syncToPeer(op *chainSyncOp) error {
	for {
		head := h.chain.CurrentHeader()
		if head.Number.Uint64() >= op.latestNumber {
			h.enableSyncedFeatures()
			if block := h.chain.GetBlock(head.Hash(), head.Number.Uint64()); block != nil {
				h.BroadcastBlock(block, false)
			}
			return nil
		}
		remaining := op.latestNumber - head.Number.Uint64()
		amount := syncBatchSize
		if remaining < uint64(amount) {
			amount = int(remaining)
		}
		headers, err := h.requestHeadersByNumber(op.peer, head.Number.Uint64()+1, amount)
		if err != nil {
			return err
		}
		if len(headers) == 0 {
			return errors.New("empty header response")
		}
		hashes := make([]common.Hash, len(headers))
		for i, header := range headers {
			expected := head.Number.Uint64() + 1 + uint64(i)
			if header.Number.Uint64() != expected {
				return errors.New("non-contiguous header response")
			}
			if i > 0 && header.ParentHash != headers[i-1].Hash() {
				return errors.New("broken header ancestry in response")
			}
			hashes[i] = header.Hash()
		}
		bodies, err := h.requestBodies(op.peer, hashes)
		if err != nil {
			return err
		}
		if len(bodies) != len(headers) {
			return errors.New("block body count mismatch")
		}
		blocks := make([]*types.Block, 0, len(headers))
		for i, header := range headers {
			body := bodies[i]
			txs, err := body.Transactions.Items()
			if err != nil {
				return err
			}
			uncles, err := body.Uncles.Items()
			if err != nil {
				return err
			}
			var withdrawals types.Withdrawals
			if body.Withdrawals != nil {
				withdrawals, err = body.Withdrawals.Items()
				if err != nil {
					return err
				}
			}
			blocks = append(blocks, types.NewBlockWithHeader(header).WithBody(types.Body{
				Transactions: txs,
				Uncles:       uncles,
				Withdrawals:  withdrawals,
			}))
		}
		if _, err := h.chain.InsertChain(blocks); err != nil {
			return err
		}
	}
}

func (h *handler) requestHeadersByNumber(peer *ethproto.Peer, origin uint64, amount int) ([]*types.Header, error) {
	resCh := make(chan *ethproto.Response, 1)
	req, err := peer.RequestHeadersByNumber(origin, amount, 0, false, resCh)
	if err != nil {
		return nil, err
	}
	defer req.Close()

	select {
	case <-h.quitSync:
		return nil, errors.New("sync stopped")
	case <-time.After(requestTimeout):
		h.removePeer(peer.ID())
		return nil, errors.New("header request timed out")
	case res := <-resCh:
		headers := ([]*types.Header)(*res.Res.(*ethproto.BlockHeadersRequest))
		res.Done <- nil
		return headers, nil
	}
}

func (h *handler) requestBodies(peer *ethproto.Peer, hashes []common.Hash) ([]ethproto.BlockBody, error) {
	resCh := make(chan *ethproto.Response, 1)
	req, err := peer.RequestBodies(hashes, resCh)
	if err != nil {
		return nil, err
	}
	defer req.Close()

	select {
	case <-h.quitSync:
		return nil, errors.New("sync stopped")
	case <-time.After(requestTimeout):
		h.removePeer(peer.ID())
		return nil, errors.New("body request timed out")
	case res := <-resCh:
		bodies := ([]ethproto.BlockBody)(*res.Res.(*ethproto.BlockBodiesResponse))
		res.Done <- nil
		return bodies, nil
	}
}
