package monitor

import (
	"context"
	"fmt"
	"log"
	"math/big"
	"sync"
	"time"

	"bsc-sniper-bot/internal/chainabi"
	"bsc-sniper-bot/internal/config"
	"bsc-sniper-bot/internal/risk"
	"bsc-sniper-bot/internal/types"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	ethtypes "github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethclient"
)

type PancakeMonitor struct {
	httpClient *ethclient.Client
	wssURLs    []string
	pollMs     int
	cfgMu      sync.RWMutex
	cfg        config.PancakeConfig
	flapEval   *risk.FlapEvaluator
	gradReg    *GraduatedRegistry
	signalCh   chan<- *types.TokenSignal

	mu       sync.Mutex
	seenLogs map[string]time.Time
	seenPool map[common.Address]bool
}

func (m *PancakeMonitor) UpdateConfig(cfg config.PancakeConfig) {
	m.cfgMu.Lock()
	m.cfg = cfg
	m.cfgMu.Unlock()
}

func (m *PancakeMonitor) getConfig() config.PancakeConfig {
	m.cfgMu.RLock()
	defer m.cfgMu.RUnlock()
	return m.cfg
}

func NewPancakeMonitor(
	httpClient *ethclient.Client,
	wssURLs []string,
	pollMs int,
	cfg config.PancakeConfig,
	flapEval *risk.FlapEvaluator,
	gradReg *GraduatedRegistry,
	signalCh chan<- *types.TokenSignal,
) *PancakeMonitor {
	if pollMs <= 0 {
		pollMs = 1200
	}
	return &PancakeMonitor{
		httpClient: httpClient,
		wssURLs:    wssURLs,
		pollMs:     pollMs,
		cfg:        cfg,
		flapEval:   flapEval,
		gradReg:    gradReg,
		signalCh:   signalCh,
		seenLogs:   make(map[string]time.Time),
		seenPool:   make(map[common.Address]bool),
	}
}

func (m *PancakeMonitor) Start(ctx context.Context) {
	go func() {
		for {
			c := m.getConfig()
			if c.Enabled && (c.EnableV2 || c.EnableV3) {
				break
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(3 * time.Second):
			}
		}
		go m.gcLoop(ctx)
		if len(m.wssURLs) > 0 {
			m.runWSSWithFallback(ctx)
		} else {
			m.runHTTPPoller(ctx)
		}
	}()
}

func (m *PancakeMonitor) gcLoop(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			now := time.Now()
			m.mu.Lock()
			for k, t := range m.seenLogs {
				if now.Sub(t) > 10*time.Minute {
					delete(m.seenLogs, k)
				}
			}
			if len(m.seenPool) > 4000 {
				m.seenPool = make(map[common.Address]bool)
			}
			m.mu.Unlock()
		}
	}
}

func (m *PancakeMonitor) watchedAddressesAndTopics() ([]common.Address, []common.Hash) {
	c := m.getConfig()
	var addrs []common.Address
	var topics []common.Hash
	if c.EnableV2 {
		addrs = append(addrs, chainabi.PancakeV2FactoryAddr)
		topics = append(topics, chainabi.TopicPancakeV2PairCreated)
	}
	if c.EnableV3 {
		addrs = append(addrs, chainabi.PancakeV3FactoryAddr)
		topics = append(topics, chainabi.TopicPancakeV3PoolCreated)
	}
	return addrs, topics
}

func (m *PancakeMonitor) runWSSWithFallback(ctx context.Context) {
	wssIdx := 0
	for {
		if ctx.Err() != nil {
			return
		}
		c := m.getConfig()
		if !c.Enabled || (!c.EnableV2 && !c.EnableV3) {
			select {
			case <-ctx.Done():
				return
			case <-time.After(3 * time.Second):
			}
			continue
		}
		addrs, topics := m.watchedAddressesAndTopics()
		subV2, subV3 := c.EnableV2, c.EnableV3
		targetWSS := m.wssURLs[wssIdx%len(m.wssURLs)]
		wssIdx++

		dctx, dcancel := context.WithTimeout(ctx, 5*time.Second)
		wssClient, err := ethclient.DialContext(dctx, targetWSS)
		dcancel()
		if err != nil {
			log.Printf("[PancakeMonitor] WSS %s dial failed (%v), bridging via HTTP pool for 20s...", targetWSS, err)
			pctx, pcancel := context.WithTimeout(ctx, 20*time.Second)
			m.runHTTPPoller(pctx)
			pcancel()
			continue
		}
		query := ethereum.FilterQuery{
			Addresses: addrs,
			Topics:    [][]common.Hash{topics},
		}
		logsCh := make(chan ethtypes.Log, 256)
		sub, err := wssClient.SubscribeFilterLogs(ctx, query, logsCh)
		if err != nil {
			wssClient.Close()
			log.Printf("[PancakeMonitor] WSS %s subscribe failed (%v), bridging via HTTP pool for 20s...", targetWSS, err)
			pctx, pcancel := context.WithTimeout(ctx, 20*time.Second)
			m.runHTTPPoller(pctx)
			pcancel()
			continue
		}
		log.Printf("[PancakeMonitor] Connected via WSS (%s, V2=%v, V3=%v)", targetWSS, subV2, subV3)

		var lastHead uint64
		watchdog := time.NewTicker(60 * time.Second)
		broken := false
		for !broken {
			select {
			case <-ctx.Done():
				watchdog.Stop()
				sub.Unsubscribe()
				wssClient.Close()
				return
			case <-watchdog.C:
				cur := m.getConfig()
				if !cur.Enabled || cur.EnableV2 != subV2 || cur.EnableV3 != subV3 {
					log.Printf("[PancakeMonitor] Config changed (enabled=%v, V2=%v, V3=%v), refreshing WSS subscription", cur.Enabled, cur.EnableV2, cur.EnableV3)
					watchdog.Stop()
					sub.Unsubscribe()
					wssClient.Close()
					broken = true
					continue
				}
				pctx, pcancel := context.WithTimeout(ctx, 4*time.Second)
				bn, perr := wssClient.BlockNumber(pctx)
				pcancel()
				if perr != nil || (lastHead > 0 && bn <= lastHead) {
					log.Printf("[PancakeMonitor] Zombie WSS detected on %s (err=%v, head=%d), forcing reconnect...", targetWSS, perr, bn)
					watchdog.Stop()
					sub.Unsubscribe()
					wssClient.Close()
					broken = true
				} else {
					lastHead = bn
				}
			case subErr := <-sub.Err():
				log.Printf("[PancakeMonitor] WSS %s dropped (%v), rotating node...", targetWSS, subErr)
				watchdog.Stop()
				sub.Unsubscribe()
				wssClient.Close()
				broken = true
				time.Sleep(1 * time.Second)
			case lg := <-logsCh:
				m.handleLog(ctx, lg)
			}
		}
	}
}

func (m *PancakeMonitor) runHTTPPoller(ctx context.Context) {
	addrs, topics := m.watchedAddressesAndTopics()
	log.Printf("[PancakeMonitor] Running HTTP block-log poller (interval=%dms)", m.pollMs)

	var lastBlock uint64
	if bn, err := m.httpClient.BlockNumber(ctx); err == nil && bn > 3 {
		lastBlock = bn - 2
	}

	ticker := time.NewTicker(time.Duration(m.pollMs) * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			addrs, topics = m.watchedAddressesAndTopics()
			if len(addrs) == 0 {
				continue
			}
			head, err := m.httpClient.BlockNumber(ctx)
			if err != nil || head <= lastBlock {
				continue
			}
			from := lastBlock + 1
			if head-from > 160 {
				log.Printf("[WARN] [PancakeMonitor] HTTP poller lagging %d blocks, skipping to head-160", head-from)
				from = head - 160
			}
			for from <= head {
				to := from + 39
				if to > head {
					to = head
				}
				query := ethereum.FilterQuery{
					FromBlock: new(big.Int).SetUint64(from),
					ToBlock:   new(big.Int).SetUint64(to),
					Addresses: addrs,
					Topics:    [][]common.Hash{topics},
				}
				logs, err := m.httpClient.FilterLogs(ctx, query)
				if err != nil {
					break
				}
				lastBlock = to
				for _, lg := range logs {
					m.handleLog(ctx, lg)
				}
				from = to + 1
			}
		}
	}
}

func (m *PancakeMonitor) handleLog(ctx context.Context, lg ethtypes.Log) {
	cfg := m.getConfig()
	if !cfg.Enabled || lg.Removed || len(lg.Topics) < 3 {
		return
	}
	key := fmt.Sprintf("%s:%d", lg.TxHash.Hex(), lg.Index)

	m.mu.Lock()
	if _, exists := m.seenLogs[key]; exists {
		m.mu.Unlock()
		return
	}
	m.seenLogs[key] = time.Now()
	m.mu.Unlock()

	token0 := common.BytesToAddress(lg.Topics[1].Bytes())
	token1 := common.BytesToAddress(lg.Topics[2].Bytes())

	var targetToken common.Address
	if token0 == chainabi.WBNBAddr {
		targetToken = token1
	} else if token1 == chainabi.WBNBAddr {
		targetToken = token0
	} else {
		// Ignore non-WBNB pairs
		return
	}

	var (
		platform types.Platform
		poolAddr common.Address
		v3Fee    uint32
	)

	switch lg.Topics[0] {
	case chainabi.TopicPancakeV2PairCreated:
		if len(lg.Data) < 32 {
			return
		}
		platform = types.PlatformPancakeV2
		poolAddr = common.BytesToAddress(lg.Data[0:32])
	case chainabi.TopicPancakeV3PoolCreated:
		if len(lg.Topics) < 4 || len(lg.Data) < 64 {
			return
		}
		platform = types.PlatformPancakeV3
		v3Fee = uint32(new(big.Int).SetBytes(lg.Topics[3].Bytes()).Uint64())
		poolAddr = common.BytesToAddress(lg.Data[32:64])
	default:
		return
	}

	m.mu.Lock()
	if m.seenPool[poolAddr] {
		m.mu.Unlock()
		return
	}
	m.seenPool[poolAddr] = true
	m.mu.Unlock()

	go m.dispatchNewPool(ctx, platform, targetToken, poolAddr, v3Fee, lg.BlockNumber)
}

func (m *PancakeMonitor) dispatchNewPool(
	ctx context.Context,
	platform types.Platform,
	token, pool common.Address,
	v3Fee uint32,
	blockNum uint64,
) {
	// Filter out 0-BNB pre-created empty pairs (e.g. Flap/Four.meme pre-launch placeholders)
	wbnbBNB := m.queryPoolWBNB(ctx, pool)
	if wbnbBNB < 0.2 {
		select {
		case <-ctx.Done():
			return
		case <-time.After(3500 * time.Millisecond):
		}
		wbnbBNB = m.queryPoolWBNB(ctx, pool)
		if wbnbBNB < 0.2 {
			// Still empty placeholder pair — drop silently without polluting radar or wasting RPC
			return
		}
	}

	sym, name := fetchERC20SymbolName(ctx, m.httpClient, token)
	// Strictly verify Flap graduation on-chain via Flap Portal (blocks fake 7777/8888 vanity spoofing)
	isFlapGrad := m.gradReg.IsGraduated(token) || (m.flapEval != nil && m.flapEval.IsVerifiedFlapGraduated(ctx, token, pool))

	log.Printf("[Pancake] New %s Pool: %s (%s) token=%s pool=%s liq=%.2f BNB flapGrad=%v",
		platform, sym, name, token.Hex(), pool.Hex(), wbnbBNB, isFlapGrad)

	sig := &types.TokenSignal{
		ID:              fmt.Sprintf("pcs-%s-%d", token.Hex()[:10], blockNum),
		Platform:        platform,
		Strategy:        types.StrategyPancakeNewPool,
		Token:           token,
		Pool:            pool,
		V3Fee:           v3Fee,
		Name:            name,
		Symbol:          sym,
		IsFlapGraduated: isFlapGrad,
		DetectedBlock:   blockNum,
		DetectedAt:      time.Now(),
	}

	select {
	case m.signalCh <- sig:
	default:
		log.Printf("[WARN] Signal queue full, dropping Pancake signal %s", token.Hex())
	}
}

func (m *PancakeMonitor) queryPoolWBNB(ctx context.Context, pool common.Address) float64 {
	cctx, cancel := context.WithTimeout(ctx, 1200*time.Millisecond)
	defer cancel()
	wbnb := chainabi.WBNBAddr
	data, err := chainabi.ERC20ABI.Pack("balanceOf", pool)
	if err != nil {
		return 0
	}
	out, err := m.httpClient.CallContract(cctx, ethereum.CallMsg{To: &wbnb, Data: data}, nil)
	if err != nil || len(out) < 32 {
		return 0
	}
	return chainabi.WeiToBNB(new(big.Int).SetBytes(out[:32]))
}
