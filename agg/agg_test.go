// Copyright 2026, Offchain Labs, Inc.
// For license information, see https://github.com/offchainlabs/nitro/blob/master/LICENSE.md

package agg

import (
	"math/big"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/consensus/ethash"
	"github.com/ethereum/go-ethereum/core"
	"github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/params"
	"github.com/ethereum/go-ethereum/rpc"
)

// pairCode stores calldata (reserve0, reserve1) packed into slot 8 and emits
// Sync(reserve0, reserve1), as UniswapV2Pair._update does.
func pairCode() []byte {
	code := []byte{
		0x60, 0x20, 0x35, // PUSH1 32 CALLDATALOAD (reserve1)
		0x60, 0x70, 0x1b, // PUSH1 112 SHL
		0x60, 0x00, 0x35, // PUSH1 0 CALLDATALOAD (reserve0)
		0x17,             // OR
		0x60, 0x08, 0x55, // PUSH1 8 SSTORE
		0x60, 0x40, 0x60, 0x00, 0x60, 0x00, 0x37, // CALLDATACOPY(0, 0, 64)
		0x7f, // PUSH32 topic
	}
	code = append(code, SyncTopic.Bytes()...)
	return append(code, 0x60, 0x40, 0x60, 0x00, 0xa1, 0x00) // LOG1(0, 64, topic) STOP
}

func packed(r0, r1 int64) common.Hash {
	return common.BigToHash(new(big.Int).Or(big.NewInt(r0), new(big.Int).Lsh(big.NewInt(r1), 112)))
}

func pair(factory, t0, t1 common.Address, r0, r1 int64) types.Account {
	return types.Account{Code: pairCode(), Storage: map[common.Hash]common.Hash{
		slotFactory:  common.BytesToHash(factory.Bytes()),
		slotToken0:   common.BytesToHash(t0.Bytes()),
		slotToken1:   common.BytesToHash(t1.Bytes()),
		slotReserves: packed(r0, r1),
	}}
}

func TestHookAndRPC(t *testing.T) {
	var (
		key, _  = crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
		sender  = crypto.PubkeyToAddress(key.PublicKey)
		factory = common.HexToAddress("0xfac0")
		other   = common.HexToAddress("0xbad0")
		tokA    = common.HexToAddress("0xaaaa")
		tokB    = common.HexToAddress("0xbbbb")
		p1      = common.HexToAddress("0x1001")
		p2      = common.HexToAddress("0x1002")
		spoof   = common.HexToAddress("0x1003")
		config  = params.AllEthashProtocolChanges
		engine  = ethash.NewFaker()
		signer  = types.LatestSigner(config)
	)
	base := new(big.Int).SetBytes(crypto.Keccak256(slotAllPairs.Bytes()))
	gspec := &core.Genesis{
		Config:  config,
		BaseFee: big.NewInt(params.InitialBaseFee),
		Alloc: types.GenesisAlloc{
			sender: {Balance: big.NewInt(params.Ether)},
			factory: {Code: []byte{0x00}, Storage: map[common.Hash]common.Hash{
				slotAllPairs:           common.BigToHash(big.NewInt(2)),
				common.BigToHash(base): common.BytesToHash(p1.Bytes()),
				common.BigToHash(new(big.Int).Add(base, common.Big1)): common.BytesToHash(p2.Bytes()),
			}},
			p1:    pair(factory, tokA, tokB, 1_000_000, 2_000_000),
			p2:    pair(factory, tokB, tokA, 3_000_000, 1_000_000),
			spoof: pair(other, tokA, tokB, 1, 1_000_000_000), // not a configured factory
		},
	}
	call := func(nonce uint64, to common.Address, r0, r1 int64) *types.Transaction {
		data := append(common.BigToHash(big.NewInt(r0)).Bytes(), common.BigToHash(big.NewInt(r1)).Bytes()...)
		tx, err := types.SignTx(types.NewTransaction(nonce, to, common.Big0, 100_000, big.NewInt(2*params.InitialBaseFee), data), signer, key)
		if err != nil {
			t.Fatal(err)
		}
		return tx
	}
	_, blocks, _ := core.GenerateChainWithGenesis(gspec, engine, 1, func(i int, b *core.BlockGen) {
		b.AddTx(call(0, p1, 1_000_000, 4_000_000)) // p1 now quotes A->B at ~4x
		b.AddTx(call(1, spoof, 1, 1_000_000_000))
	})

	bc, err := core.NewBlockChain(rawdb.NewMemoryDatabase(), nil, gspec, engine, core.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Stop()

	r, err := NewRouter(bc, &Config{V2Factories: []string{factory.Hex()}, V2FeeBps: 30})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Start(); err != nil {
		t.Fatal(err)
	}
	defer r.Stop()

	srv := rpc.NewServer()
	if err := srv.RegisterName("agg", &API{r}); err != nil {
		t.Fatal(err)
	}
	client := rpc.DialInProc(srv)
	defer client.Close()

	amount := (*hexutil.Big)(big.NewInt(10_000))
	route := func() Route {
		var got Route
		if err := client.Call(&got, "agg_getRoute", tokA, tokB, amount); err != nil {
			t.Fatal(err)
		}
		return got
	}

	// Genesis: discovered from factory allPairs; p2 (B/A, 1M A : 3M B) beats p1 (1M A : 2M B).
	var head Head
	if err := client.Call(&head, "agg_head"); err != nil {
		t.Fatal(err)
	}
	if head.Number != 0 || head.Pools != 2 {
		t.Fatalf("genesis head %+v, want block 0 with 2 pools", head)
	}
	if got, want := route(), amountOut(big.NewInt(10_000), big.NewInt(1_000_000), big.NewInt(3_000_000), 30); got.Pool != p2 || got.AmountOut.ToInt().Cmp(want) != 0 {
		t.Fatalf("genesis route %+v, want p2 %v", got, want)
	}

	// Block 1 through the commit path that fires ChainEvent.
	if _, err := bc.InsertChain(blocks); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for head.Number != 1 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
		if err := client.Call(&head, "agg_head"); err != nil {
			t.Fatal(err)
		}
	}
	if head.Number != 1 || head.Hash != blocks[0].Hash() || head.Pools != 2 {
		t.Fatalf("head %+v, want block 1 %s with 2 pools (spoof ignored)", head, blocks[0].Hash())
	}
	want := amountOut(big.NewInt(10_000), big.NewInt(1_000_000), big.NewInt(4_000_000), 30)
	got := route()
	if got.Pool != p1 || got.AmountOut.ToInt().Cmp(want) != 0 || got.Block != 1 {
		t.Fatalf("block 1 route %+v, want p1 %v at block 1", got, want)
	}
	// UniswapV2Library.getAmountOut: 10000*997*4e6 / (1e6*1000 + 10000*997).
	if want.Int64() != 39486 {
		t.Fatalf("amountOut %v, want 39486", want)
	}
}
