// Copyright 2026, Offchain Labs, Inc.
// For license information, see https://github.com/offchainlabs/nitro/blob/master/LICENSE.md

// Package agg is a proof of concept of in-process routing: a post-block hook that keeps
// Uniswap V2-style pool state from the node's own state, and an "agg" RPC namespace that
// quotes against it. Pools are discovered from state (factory allPairs) and from Sync logs
// in each committed block; a pool is trusted only if its factory slot names a configured
// factory.
package agg

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"sync"

	"github.com/spf13/pflag"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core"
	"github.com/ethereum/go-ethereum/core/state"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/event"
	"github.com/ethereum/go-ethereum/log"
	"github.com/ethereum/go-ethereum/node"
	"github.com/ethereum/go-ethereum/rpc"
)

type Config struct {
	Enable      bool     `koanf:"enable"`
	V2Factories []string `koanf:"v2-factories"`
	V2FeeBps    uint64   `koanf:"v2-fee-bps"`
}

var ConfigDefault = Config{V2FeeBps: 30}

func ConfigAddOptions(prefix string, f *pflag.FlagSet) {
	f.Bool(prefix+".enable", ConfigDefault.Enable, "enable the agg post-block hook and the agg RPC namespace (auth-RPC only)")
	f.StringSlice(prefix+".v2-factories", ConfigDefault.V2Factories, "Uniswap V2-style factories whose pairs are routed")
	f.Uint64(prefix+".v2-fee-bps", ConfigDefault.V2FeeBps, "swap fee of those factories in basis points")
}

// UniswapV2Pair and UniswapV2Factory storage layout.
var (
	SyncTopic    = crypto.Keccak256Hash([]byte("Sync(uint112,uint112)"))
	slotFactory  = common.BigToHash(big.NewInt(5))
	slotToken0   = common.BigToHash(big.NewInt(6))
	slotToken1   = common.BigToHash(big.NewInt(7))
	slotReserves = common.BigToHash(big.NewInt(8))
	slotAllPairs = common.BigToHash(big.NewInt(3))
	mask112      = new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 112), big.NewInt(1))
)

type Pool struct {
	Address  common.Address
	Token0   common.Address
	Token1   common.Address
	Reserve0 *big.Int
	Reserve1 *big.Int
	Block    uint64
}

type Router struct {
	bc        *core.BlockChain
	factories map[common.Address]bool
	feeBps    uint64

	ch   chan core.ChainEvent
	sub  event.Subscription
	done chan struct{}

	mu    sync.RWMutex
	head  *types.Header
	pools map[common.Address]Pool
}

func NewRouter(bc *core.BlockChain, cfg *Config) (*Router, error) {
	r := &Router{bc: bc, factories: map[common.Address]bool{}, feeBps: cfg.V2FeeBps, pools: map[common.Address]Pool{}}
	for _, f := range cfg.V2Factories {
		if !common.IsHexAddress(f) {
			return nil, fmt.Errorf("agg: bad factory %q", f)
		}
		r.factories[common.HexToAddress(f)] = true
	}
	return r, nil
}

// Attach registers the router as a node lifecycle and its API on the authenticated RPC only.
func Attach(stack *node.Node, bc *core.BlockChain, cfg *Config) error {
	r, err := NewRouter(bc, cfg)
	if err != nil {
		return err
	}
	stack.RegisterLifecycle(r)
	stack.RegisterAPIs([]rpc.API{{Namespace: "agg", Service: &API{r}, Authenticated: true}})
	return nil
}

// Start subscribes before the cold read, so a block committed in between is applied twice
// at worst, never missed. The channel is buffered because Feed.Send blocks block commit
// until every subscriber has received.
func (r *Router) Start() error {
	r.ch = make(chan core.ChainEvent, 256)
	r.done = make(chan struct{})
	r.sub = r.bc.SubscribeChainEvent(r.ch)
	head := r.bc.CurrentBlock()
	if err := r.discover(head); err != nil {
		r.sub.Unsubscribe()
		return err
	}
	go r.loop()
	return nil
}

func (r *Router) Stop() error {
	r.sub.Unsubscribe()
	<-r.done
	return nil
}

func (r *Router) loop() {
	defer close(r.done)
	for {
		select {
		case ev := <-r.ch:
			if err := r.apply(ev); err != nil {
				log.Error("agg: apply block", "number", ev.Header.Number, "err", err)
			}
		case <-r.sub.Err():
			return
		}
	}
}

func (r *Router) stateAt(h *types.Header) (*state.StateDB, error) {
	return r.bc.StateAt(h.Root, h.Number, h.Time)
}

// discover enumerates every configured factory's allPairs at head: the cold snapshot.
func (r *Router) discover(head *types.Header) error {
	st, err := r.stateAt(head)
	if err != nil {
		return err
	}
	base := new(big.Int).SetBytes(crypto.Keccak256(slotAllPairs.Bytes()))
	var found []common.Address
	for f := range r.factories {
		n := st.GetState(f, slotAllPairs).Big().Uint64()
		for i := uint64(0); i < n; i++ {
			slot := common.BigToHash(new(big.Int).Add(base, new(big.Int).SetUint64(i)))
			found = append(found, common.BytesToAddress(st.GetState(f, slot).Bytes()))
		}
	}
	r.install(head, st, found)
	return nil
}

// apply reads the post-block state of every pool that emitted Sync in the block.
func (r *Router) apply(ev core.ChainEvent) error {
	var touched []common.Address
	for _, rc := range ev.Receipts {
		for _, l := range rc.Logs {
			if len(l.Topics) > 0 && l.Topics[0] == SyncTopic {
				touched = append(touched, l.Address)
			}
		}
	}
	st, err := r.stateAt(ev.Header)
	if err != nil {
		return err
	}
	r.install(ev.Header, st, touched)
	return nil
}

func (r *Router) install(h *types.Header, st *state.StateDB, addrs []common.Address) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, a := range addrs {
		if !r.factories[common.BytesToAddress(st.GetState(a, slotFactory).Bytes())] {
			continue
		}
		packed := st.GetState(a, slotReserves).Big()
		r.pools[a] = Pool{
			Address:  a,
			Token0:   common.BytesToAddress(st.GetState(a, slotToken0).Bytes()),
			Token1:   common.BytesToAddress(st.GetState(a, slotToken1).Bytes()),
			Reserve0: new(big.Int).And(packed, mask112),
			Reserve1: new(big.Int).And(new(big.Int).Rsh(packed, 112), mask112),
			Block:    h.Number.Uint64(),
		}
	}
	r.head = h
}

type API struct{ r *Router }

type Head struct {
	Number hexutil.Uint64 `json:"number"`
	Hash   common.Hash    `json:"hash"`
	Pools  int            `json:"pools"`
}

func (a *API) Head(ctx context.Context) (Head, error) {
	a.r.mu.RLock()
	defer a.r.mu.RUnlock()
	if a.r.head == nil {
		return Head{}, errors.New("agg: no head yet")
	}
	return Head{Number: hexutil.Uint64(a.r.head.Number.Uint64()), Hash: a.r.head.Hash(), Pools: len(a.r.pools)}, nil
}

type Route struct {
	Block     hexutil.Uint64 `json:"block"`
	BlockHash common.Hash    `json:"blockHash"`
	Pool      common.Address `json:"pool"`
	AmountOut *hexutil.Big   `json:"amountOut"`
}

// GetRoute returns the best single-hop V2 route at the hook's head. Calldata is not built
// here: settlement stays with the quoter.
func (a *API) GetRoute(ctx context.Context, tokenIn, tokenOut common.Address, amountIn *hexutil.Big) (Route, error) {
	a.r.mu.RLock()
	defer a.r.mu.RUnlock()
	if a.r.head == nil {
		return Route{}, errors.New("agg: no head yet")
	}
	in := amountIn.ToInt()
	best := Route{Block: hexutil.Uint64(a.r.head.Number.Uint64()), BlockHash: a.r.head.Hash()}
	for _, p := range a.r.pools {
		var rIn, rOut *big.Int
		switch {
		case p.Token0 == tokenIn && p.Token1 == tokenOut:
			rIn, rOut = p.Reserve0, p.Reserve1
		case p.Token1 == tokenIn && p.Token0 == tokenOut:
			rIn, rOut = p.Reserve1, p.Reserve0
		default:
			continue
		}
		out := amountOut(in, rIn, rOut, a.r.feeBps)
		if best.AmountOut == nil || out.Cmp(best.AmountOut.ToInt()) > 0 {
			best.Pool, best.AmountOut = p.Address, (*hexutil.Big)(out)
		}
	}
	if best.AmountOut == nil {
		return Route{}, errors.New("agg: no pool for pair")
	}
	return best, nil
}

// amountOut is UniswapV2Library.getAmountOut with the fee in basis points.
func amountOut(in, rIn, rOut *big.Int, feeBps uint64) *big.Int {
	inWithFee := new(big.Int).Mul(in, new(big.Int).SetUint64(10000-feeBps))
	num := new(big.Int).Mul(inWithFee, rOut)
	den := new(big.Int).Add(new(big.Int).Mul(rIn, big.NewInt(10000)), inWithFee)
	return num.Div(num, den)
}
