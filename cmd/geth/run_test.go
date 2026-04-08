// Copyright 2016 The go-ethereum Authors
// This file is part of go-ethereum.
//
// go-ethereum is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// go-ethereum is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with go-ethereum. If not, see <http://www.gnu.org/licenses/>.

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"runtime"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/internal/cmdtest"
	"github.com/ethereum/go-ethereum/internal/reexec"
	"github.com/ethereum/go-ethereum/rpc"
)

type testgeth struct {
	*cmdtest.TestCmd

	// template variables for expect
	Datadir   string
	Etherbase string
}

func init() {
	// Run the app if we've been exec'd as "geth-test" in runGeth.
	reexec.Register("geth-test", func() {
		if err := app.Run(os.Args); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	})
}

func TestMain(m *testing.M) {
	// check if we have been reexec'd
	if reexec.Init() {
		return
	}
	os.Exit(m.Run())
}

func initGeth(t *testing.T) string {
	args := []string{"--networkid=42", "init", "./testdata/clique.json"}
	t.Logf("Initializing geth: %v ", args)
	g := runGeth(t, args...)
	datadir := g.Datadir
	g.WaitExit()
	return datadir
}

func initLegacyCliqueGeth(t *testing.T) string {
	genesis, err := os.ReadFile("./testdata/clique.json")
	if err != nil {
		t.Fatalf("failed to read clique genesis: %v", err)
	}
	var payload map[string]any
	if err := json.Unmarshal(genesis, &payload); err != nil {
		t.Fatalf("failed to decode clique genesis: %v", err)
	}
	config, ok := payload["config"].(map[string]any)
	if !ok {
		t.Fatal("clique genesis config is missing")
	}
	delete(config, "terminalTotalDifficulty")
	legacyGenesis, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("failed to encode legacy clique genesis: %v", err)
	}
	genesisPath := t.TempDir() + "/legacy-clique.json"
	if err := os.WriteFile(genesisPath, legacyGenesis, 0600); err != nil {
		t.Fatalf("failed to write legacy clique genesis: %v", err)
	}
	args := []string{"--networkid=42", "init", genesisPath}
	t.Logf("Initializing legacy clique geth: %v ", args)
	g := runGeth(t, args...)
	datadir := g.Datadir
	g.WaitExit()
	return datadir
}

// spawns geth with the given command line args. If the args don't set --datadir, the
// child g gets a temporary data directory.
func runGeth(t *testing.T, args ...string) *testgeth {
	tt := &testgeth{}
	tt.TestCmd = cmdtest.NewTestCmd(t, tt)
	for i, arg := range args {
		switch arg {
		case "--datadir":
			if i < len(args)-1 {
				tt.Datadir = args[i+1]
			}
		case "--miner.etherbase":
			if i < len(args)-1 {
				tt.Etherbase = args[i+1]
			}
		}
	}
	if tt.Datadir == "" {
		// The temporary datadir will be removed automatically if something fails below.
		tt.Datadir = t.TempDir()
		args = append([]string{"--datadir", tt.Datadir}, args...)
	}

	// Boot "geth". This actually runs the test binary but the TestMain
	// function will prevent any tests from running.
	tt.Run("geth-test", args...)

	return tt
}

// waitForEndpoint attempts to connect to an RPC endpoint until it succeeds.
func waitForEndpoint(t *testing.T, endpoint string, timeout time.Duration) {
	probe := func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		c, err := rpc.DialContext(ctx, endpoint)
		if c != nil {
			_, err = c.SupportedModules()
			c.Close()
		}
		return err == nil
	}

	start := time.Now()
	for {
		if probe() {
			return
		}
		if time.Since(start) > timeout {
			t.Fatal("endpoint", endpoint, "did not open within", timeout)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func TestUnlockCliqueMining(t *testing.T) {
	datadir := initLegacyCliqueGeth(t)
	coinbase := "0x02f0d131f1f97aef08aec6e3291b957d9efe7105"

	importer := runGeth(t, "--datadir", datadir, "--lightkdf", "account", "import", "-password", "./testdata/password.txt", "./testdata/key.prv")
	importer.Expect("Address: {02f0d131f1f97aef08aec6e3291b957d9efe7105}\n")
	importer.ExpectExit()

	var ipc string
	if runtime.GOOS == "windows" {
		ipc = `\\.\pipe\geth-unlock-` + fmt.Sprintf("%d", time.Now().UnixNano())
	} else {
		ipc = datadir + "/geth-unlock.ipc"
	}
	geth := runGeth(t,
		"--datadir", datadir,
		"--networkid", "42",
		"--syncmode=full",
		"--authrpc.port", "0",
		"--port", "0",
		"--nat", "none",
		"--nodiscover",
		"--maxpeers", "0",
		"--cache", "64",
		"--datadir.minfreedisk", "0",
		"--ipcpath", ipc,
		"--unlock", coinbase,
		"--password", "./testdata/password.txt",
		"--mine",
		"--miner.etherbase", coinbase,
	)
	defer geth.Kill()

	waitForEndpoint(t, ipc, 2*time.Minute)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client, err := rpc.DialIPC(ctx, ipc)
	if err != nil {
		t.Fatalf("failed to dial geth IPC: %v", err)
	}
	defer client.Close()

	tick := time.NewTicker(500 * time.Millisecond)
	defer tick.Stop()

	for {
		var blockNumber hexutil.Uint64
		if err := client.CallContext(ctx, &blockNumber, "eth_blockNumber"); err != nil {
			t.Fatalf("failed to fetch block number: %v", err)
		}
		if uint64(blockNumber) > 0 {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("timed out waiting for unlocked clique miner to produce a block")
		case <-tick.C:
		}
	}
}
