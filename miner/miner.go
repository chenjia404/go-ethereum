// Copyright 2014 The go-ethereum Authors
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

// Package miner implements Ethereum block creation and mining.
package miner

import (
	"context"
	"fmt"
	"math/big"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/consensus"
	"github.com/ethereum/go-ethereum/core"
	"github.com/ethereum/go-ethereum/core/state"
	"github.com/ethereum/go-ethereum/core/txpool"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/log"
	"github.com/ethereum/go-ethereum/params"
)

// Backend wraps all methods required for mining. Only full node is capable
// to offer all the functions here.
type Backend interface {
	BlockChain() *core.BlockChain
	TxPool() *txpool.TxPool
}

type blockBroadcaster interface {
	BroadcastMinedBlock(*types.Block)
}

// Config is the configuration parameters of mining.
type Config struct {
	Etherbase           common.Address `toml:"-"`          // Deprecated
	PendingFeeRecipient common.Address `toml:"-"`          // Address for pending block rewards.
	ExtraData           hexutil.Bytes  `toml:",omitempty"` // Block extra data set by the miner
	GasCeil             uint64         // Target gas ceiling for mined blocks.
	GasPrice            *big.Int       // Minimum gas price for mining a transaction
	Recommit            time.Duration  // The time interval for miner to re-create mining work.
	MaxBlobsPerBlock    int            // Maximum number of blobs per block (0 for unset uses protocol default)
}

// DefaultConfig contains default settings for miner.
var DefaultConfig = Config{
	GasCeil:  60_000_000,
	GasPrice: big.NewInt(params.GWei / 1000),

	// The default recommit time is chosen as two seconds since
	// consensus-layer usually will wait a half slot of time(6s)
	// for payload generation. It should be enough for Geth to
	// run 3 rounds.
	Recommit: 2 * time.Second,
}

// Miner is the main object which takes care of submitting new work to consensus
// engine and gathering the sealing result.
type Miner struct {
	confMu      sync.RWMutex // The lock used to protect the config fields: GasCeil, GasTip and Extradata
	config      *Config
	chainConfig *params.ChainConfig
	engine      consensus.Engine
	txpool      *txpool.TxPool
	prio        []common.Address // A list of senders to prioritize
	chain       *core.BlockChain
	pending     *pending
	pendingMu   sync.Mutex // Lock protects the pending block
	broadcast   func(*types.Block)
	mining      atomic.Bool
	startStopMu sync.Mutex
	stopCh      chan struct{}
	doneCh      chan struct{}
}

// New creates a new miner with provided config.
func New(eth Backend, config Config, engine consensus.Engine) *Miner {
	miner := &Miner{
		config:      &config,
		chainConfig: eth.BlockChain().Config(),
		engine:      engine,
		txpool:      eth.TxPool(),
		chain:       eth.BlockChain(),
		pending:     &pending{},
	}
	if broadcaster, ok := eth.(blockBroadcaster); ok {
		miner.broadcast = broadcaster.BroadcastMinedBlock
	}
	return miner
}

// Pending returns the currently pending block and associated receipts, logs
// and statedb. The returned values can be nil in case the pending block is
// not initialized.
func (miner *Miner) Pending() (*types.Block, types.Receipts, *state.StateDB) {
	pending := miner.getPending()
	if pending == nil {
		return nil, nil, nil
	}
	return pending.block, pending.receipts, pending.stateDB.Copy()
}

// SetExtra sets the content used to initialize the block extra field.
func (miner *Miner) SetExtra(extra []byte) error {
	if uint64(len(extra)) > params.MaximumExtraDataSize {
		return fmt.Errorf("extra exceeds max length. %d > %v", len(extra), params.MaximumExtraDataSize)
	}
	miner.confMu.Lock()
	miner.config.ExtraData = extra
	miner.confMu.Unlock()
	return nil
}

// SetPrioAddresses sets a list of addresses to prioritize for transaction inclusion.
func (miner *Miner) SetPrioAddresses(prio []common.Address) {
	miner.confMu.Lock()
	miner.prio = prio
	miner.confMu.Unlock()
}

// SetGasCeil sets the gaslimit to strive for when mining blocks post 1559.
// For pre-1559 blocks, it sets the ceiling.
func (miner *Miner) SetGasCeil(ceil uint64) {
	miner.confMu.Lock()
	miner.config.GasCeil = ceil
	miner.confMu.Unlock()
}

// SetGasTip sets the minimum gas tip for inclusion.
func (miner *Miner) SetGasTip(tip *big.Int) error {
	miner.confMu.Lock()
	miner.config.GasPrice = tip
	miner.confMu.Unlock()
	return nil
}

// BuildPayload builds the payload according to the provided parameters.
func (miner *Miner) BuildPayload(ctx context.Context, args *BuildPayloadArgs, witness bool) (*Payload, error) {
	return miner.buildPayload(ctx, args, witness)
}

// Start starts the legacy local sealing loop.
func (miner *Miner) Start() {
	miner.startStopMu.Lock()
	defer miner.startStopMu.Unlock()

	if miner.mining.Load() {
		return
	}
	stopCh := make(chan struct{})
	doneCh := make(chan struct{})
	miner.stopCh = stopCh
	miner.doneCh = doneCh
	miner.mining.Store(true)

	go miner.sealLoop(stopCh, doneCh)
}

// Stop stops the legacy local sealing loop.
func (miner *Miner) Stop() {
	miner.startStopMu.Lock()
	if !miner.mining.Load() {
		miner.startStopMu.Unlock()
		return
	}
	stopCh := miner.stopCh
	doneCh := miner.doneCh
	miner.stopCh = nil
	miner.doneCh = nil
	miner.mining.Store(false)
	close(stopCh)
	miner.startStopMu.Unlock()

	<-doneCh
}

// Close stops the miner and releases associated goroutines.
func (miner *Miner) Close() {
	miner.Stop()
}

// Mining returns whether the legacy local sealing loop is active.
func (miner *Miner) Mining() bool {
	return miner.mining.Load()
}

// Hashrate returns the underlying PoW hashrate when available.
func (miner *Miner) Hashrate() uint64 {
	return 0
}

// SetRecommitInterval sets the interval for rebuilding sealing work.
func (miner *Miner) SetRecommitInterval(interval time.Duration) {
	miner.confMu.Lock()
	miner.config.Recommit = interval
	miner.confMu.Unlock()
}

// SetEtherbase sets the legacy local mining address.
func (miner *Miner) SetEtherbase(addr common.Address) {
	miner.confMu.Lock()
	miner.config.Etherbase = addr
	miner.config.PendingFeeRecipient = addr
	miner.confMu.Unlock()
}

// getPending retrieves the pending block based on the current head block.
// The result might be nil if pending generation is failed.
func (miner *Miner) getPending() *newPayloadResult {
	header := miner.chain.CurrentHeader()
	miner.pendingMu.Lock()
	defer miner.pendingMu.Unlock()

	if cached := miner.pending.resolve(header.Hash()); cached != nil {
		return cached
	}
	var (
		timestamp  = uint64(time.Now().Unix())
		withdrawal types.Withdrawals
	)
	if miner.chainConfig.IsShanghai(new(big.Int).Add(header.Number, big.NewInt(1)), timestamp) {
		withdrawal = []*types.Withdrawal{}
	}
	ret := miner.generateWork(context.Background(),
		&generateParams{
			timestamp:   timestamp,
			forceTime:   false,
			parentHash:  header.Hash(),
			coinbase:    miner.config.PendingFeeRecipient,
			random:      common.Hash{},
			withdrawals: withdrawal,
			beaconRoot:  nil,
			noTxs:       false,
		}, false) // we will never make a witness for a pending block
	if ret.err != nil {
		return nil
	}
	miner.pending.update(header.Hash(), ret)
	return ret
}

func (miner *Miner) sealLoop(stopCh <-chan struct{}, doneCh chan<- struct{}) {
	defer close(doneCh)

	headCh := make(chan core.ChainEvent, 16)
	headSub := miner.chain.SubscribeChainEvent(headCh)
	defer headSub.Unsubscribe()

	txsCh := make(chan core.NewTxsEvent, 16)
	txsSub := miner.txpool.SubscribeTransactions(txsCh, false)
	defer txsSub.Unsubscribe()

	timer := time.NewTimer(0)
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	defer timer.Stop()

	resetTimer := func(interval time.Duration) {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(interval)
	}
	stopSeal := func(ch chan struct{}) {
		if ch != nil {
			close(ch)
		}
	}
	nextInterval := func() time.Duration {
		miner.confMu.RLock()
		defer miner.confMu.RUnlock()
		return miner.config.Recommit
	}
	nextCoinbase := func() common.Address {
		miner.confMu.RLock()
		defer miner.confMu.RUnlock()
		if miner.config.Etherbase != (common.Address{}) {
			return miner.config.Etherbase
		}
		return miner.config.PendingFeeRecipient
	}

	trigger := true
	for {
		if trigger {
			parent := miner.chain.CurrentBlock()
			result := miner.generateWork(context.Background(), &generateParams{
				timestamp:  uint64(time.Now().Unix()),
				forceTime:  false,
				parentHash: parent.Hash(),
				coinbase:   nextCoinbase(),
			}, false)
			if result.err != nil {
				log.Warn("Failed to build clique sealing work", "err", result.err)
				trigger = false
				resetTimer(nextInterval())
				goto wait
			}
			results := make(chan *types.Block, 1)
			sealStop := make(chan struct{})
			if err := miner.engine.Seal(miner.chain, result.block, results, sealStop); err != nil {
				stopSeal(sealStop)
				log.Debug("Legacy sealing attempt skipped", "number", result.block.NumberU64(), "err", err)
				trigger = false
				resetTimer(nextInterval())
				goto wait
			}
			trigger = false
			resetTimer(nextInterval())
			for {
				select {
				case <-stopCh:
					stopSeal(sealStop)
					return
				case <-headSub.Err():
					stopSeal(sealStop)
					return
				case <-txsSub.Err():
					stopSeal(sealStop)
					return
				case event := <-headCh:
					if event.Header != nil && event.Header.Hash() != parent.Hash() {
						stopSeal(sealStop)
						trigger = true
						goto next
					}
				case <-txsCh:
					stopSeal(sealStop)
					trigger = true
					goto next
				case <-timer.C:
					stopSeal(sealStop)
					trigger = true
					goto next
				case sealed := <-results:
					if sealed == nil {
						trigger = true
						goto next
					}
					if miner.chain.CurrentBlock().Hash() != sealed.ParentHash() {
						trigger = true
						goto next
					}
					if _, err := miner.chain.InsertChain(types.Blocks{sealed}); err != nil {
						log.Warn("Failed to import sealed clique block", "number", sealed.NumberU64(), "hash", sealed.Hash(), "err", err)
						trigger = true
						goto next
					}
					if miner.broadcast != nil && miner.chain.CurrentBlock().Hash() == sealed.Hash() {
						miner.broadcast(sealed)
					}
					trigger = true
					goto next
				}
			}
		}

	wait:
		select {
		case <-stopCh:
			return
		case <-headSub.Err():
			return
		case <-txsSub.Err():
			return
		case <-timer.C:
			trigger = true
		case <-txsCh:
			trigger = true
		case <-headCh:
			trigger = true
		}
	next:
	}
}
