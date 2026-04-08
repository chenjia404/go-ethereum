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

// Package fetcher contains the announcement based header, blocks or transaction synchronisation.
package fetcher

import (
	"errors"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	ethproto "github.com/ethereum/go-ethereum/eth/protocols/eth"
	"github.com/ethereum/go-ethereum/log"
)

const fetchTimeout = 5 * time.Second

// HeaderRetrievalFn is a callback type for retrieving a header from the local chain.
type HeaderRetrievalFn func(common.Hash) *types.Header

// blockRetrievalFn is a callback type for retrieving a block from the local chain.
type blockRetrievalFn func(common.Hash) *types.Block

// headerRequesterFn is a callback type for sending a header retrieval request.
type headerRequesterFn func(common.Hash, chan *ethproto.Response) (*ethproto.Request, error)

// bodyRequesterFn is a callback type for sending a body retrieval request.
type bodyRequesterFn func([]common.Hash, chan *ethproto.Response) (*ethproto.Request, error)

// headerVerifierFn is a callback type to verify a block's header for fast propagation.
type headerVerifierFn func(header *types.Header) error

// blockBroadcasterFn is a callback type for broadcasting a block to connected peers.
type blockBroadcasterFn func(block *types.Block, propagate bool)

// chainHeightFn is a callback type to retrieve the current chain height.
type chainHeightFn func() uint64

// headersInsertFn is a callback type to insert a batch of headers into the local chain.
type headersInsertFn func(headers []*types.Header) (int, error)

// chainInsertFn is a callback type to insert a batch of blocks into the local chain.
type chainInsertFn func(types.Blocks) (int, error)

// peerDropFn is a callback type for dropping a peer detected as malicious.
type peerDropFn func(id string)

// BlockFetcher retrieves announced blocks and inserts them into the chain.
type BlockFetcher struct {
	mu      sync.Mutex
	pending map[common.Hash]struct{}
	quit    chan struct{}

	getBlock       blockRetrievalFn
	verifyHeader   headerVerifierFn
	broadcastBlock blockBroadcasterFn
	chainHeight    chainHeightFn
	insertChain    chainInsertFn
	dropPeer       peerDropFn
}

// NewBlockFetcher creates a block fetcher to retrieve blocks based on hash announcements.
func NewBlockFetcher(light bool, getHeader HeaderRetrievalFn, getBlock blockRetrievalFn, verifyHeader headerVerifierFn, broadcastBlock blockBroadcasterFn, chainHeight chainHeightFn, insertHeaders headersInsertFn, insertChain chainInsertFn, dropPeer peerDropFn) *BlockFetcher {
	return &BlockFetcher{
		pending:        make(map[common.Hash]struct{}),
		quit:           make(chan struct{}),
		getBlock:       getBlock,
		verifyHeader:   verifyHeader,
		broadcastBlock: broadcastBlock,
		chainHeight:    chainHeight,
		insertChain:    insertChain,
		dropPeer:       dropPeer,
	}
}

// Start boots the block fetcher.
func (f *BlockFetcher) Start() {}

// Stop terminates the block fetcher.
func (f *BlockFetcher) Stop() {
	select {
	case <-f.quit:
	default:
		close(f.quit)
	}
}

// Notify announces the fetcher of the potential availability of a new block in the network.
func (f *BlockFetcher) Notify(peer string, hash common.Hash, number uint64, _ time.Time, headerFetcher headerRequesterFn, bodyFetcher bodyRequesterFn) error {
	if f.getBlock(hash) != nil {
		return nil
	}
	if !f.track(hash) {
		return nil
	}
	go f.fetch(peer, hash, number, headerFetcher, bodyFetcher)
	return nil
}

// Enqueue injects a block directly.
func (f *BlockFetcher) Enqueue(peer string, block *types.Block) error {
	if f.getBlock(block.Hash()) != nil {
		return nil
	}
	if !f.track(block.Hash()) {
		return nil
	}
	go f.importBlock(peer, block)
	return nil
}

func (f *BlockFetcher) track(hash common.Hash) bool {
	f.mu.Lock()
	defer f.mu.Unlock()

	select {
	case <-f.quit:
		return false
	default:
	}
	if _, ok := f.pending[hash]; ok {
		return false
	}
	f.pending[hash] = struct{}{}
	return true
}

func (f *BlockFetcher) untrack(hash common.Hash) {
	f.mu.Lock()
	delete(f.pending, hash)
	f.mu.Unlock()
}

func (f *BlockFetcher) fetch(peer string, hash common.Hash, number uint64, headerFetcher headerRequesterFn, bodyFetcher bodyRequesterFn) {
	defer f.untrack(hash)

	headerResp := make(chan *ethproto.Response, 1)
	headerReq, err := headerFetcher(hash, headerResp)
	if err != nil {
		log.Debug("Failed to request announced header", "peer", peer, "hash", hash, "err", err)
		return
	}
	defer headerReq.Close()

	var header *types.Header
	select {
	case <-f.quit:
		return
	case <-time.After(fetchTimeout):
		f.dropPeer(peer)
		return
	case resp := <-headerResp:
		headers := ([]*types.Header)(*resp.Res.(*ethproto.BlockHeadersRequest))
		if len(headers) != 1 || headers[0].Hash() != hash || headers[0].Number.Uint64() != number {
			resp.Done <- errors.New("invalid announced header response")
			f.dropPeer(peer)
			return
		}
		header = headers[0]
		resp.Done <- nil
	}
	if err := f.verifyHeader(header); err != nil {
		log.Debug("Rejected announced header", "peer", peer, "hash", hash, "err", err)
		return
	}

	bodyResp := make(chan *ethproto.Response, 1)
	bodyReq, err := bodyFetcher([]common.Hash{hash}, bodyResp)
	if err != nil {
		log.Debug("Failed to request announced body", "peer", peer, "hash", hash, "err", err)
		return
	}
	defer bodyReq.Close()

	select {
	case <-f.quit:
		return
	case <-time.After(fetchTimeout):
		f.dropPeer(peer)
		return
	case resp := <-bodyResp:
		bodies := ([]ethproto.BlockBody)(*resp.Res.(*ethproto.BlockBodiesResponse))
		if len(bodies) != 1 {
			resp.Done <- errors.New("invalid announced body response")
			f.dropPeer(peer)
			return
		}
		body := bodies[0]
		txs, err := body.Transactions.Items()
		if err != nil {
			resp.Done <- err
			f.dropPeer(peer)
			return
		}
		uncles, err := body.Uncles.Items()
		if err != nil {
			resp.Done <- err
			f.dropPeer(peer)
			return
		}
		var withdrawals types.Withdrawals
		if body.Withdrawals != nil {
			withdrawals, err = body.Withdrawals.Items()
			if err != nil {
				resp.Done <- err
				f.dropPeer(peer)
				return
			}
		}
		resp.Done <- nil
		f.importBlock(peer, types.NewBlockWithHeader(header).WithBody(types.Body{
			Transactions: txs,
			Uncles:       uncles,
			Withdrawals:  withdrawals,
		}))
	}
}

func (f *BlockFetcher) importBlock(peer string, block *types.Block) {
	if f.getBlock(block.Hash()) != nil {
		return
	}
	if err := f.verifyHeader(block.Header()); err != nil {
		log.Debug("Rejected propagated block", "peer", peer, "hash", block.Hash(), "err", err)
		return
	}
	if _, err := f.insertChain(types.Blocks{block}); err != nil {
		log.Debug("Failed to import propagated block", "peer", peer, "number", block.NumberU64(), "hash", block.Hash(), "err", err)
		return
	}
	if f.broadcastBlock != nil && block.NumberU64()+1 >= f.chainHeight() {
		f.broadcastBlock(block, false)
	}
}
