package chainabi

import (
	_ "embed"
	"fmt"
	"math"
	"math/big"
	"strings"

	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
)

//go:embed artifacts/HoneypotInspector.bin-runtime
var inspectorRuntimeHex string

//go:embed artifacts/HoneypotInspector.abi.json
var inspectorABIJSON string

var (
	ZeroAddr = common.HexToAddress("0x0000000000000000000000000000000000000000")
	DeadAddr = common.HexToAddress("0x000000000000000000000000000000000000dEaD")
	WBNBAddr = common.HexToAddress("0xbb4CdB9CBd36B01bD1cBaEBF2De08d9173bc095c")

	// Flap.sh BSC Mainnet Core Entrypoint
	FlapPortalAddr = common.HexToAddress("0xe2cE6ab80874Fa9Fa2aAE65D277Dd6B8e65C9De0")

	// Four.meme BSC Mainnet Core Entrypoints (TokenManager2 + TokenManagerHelper3)
	FourMemeManager2Addr = common.HexToAddress("0x5c952063c7fc8610FFDB798152D69F0B9550762b")
	FourMemeHelper3Addr  = common.HexToAddress("0xF251F83e40a78868FcfA3FA4599Dad6494E46034")

	// PancakeSwap V2 & V3 BSC Mainnet
	PancakeV2FactoryAddr     = common.HexToAddress("0xcA143Ce32Fe78f1f7019d7d551a6402fC5350c73")
	PancakeV2RouterAddr      = common.HexToAddress("0x10ED43C718714eb63d5aA57B78B54704E256024E")
	PancakeV3FactoryAddr     = common.HexToAddress("0x0BFbCF9fa4f9C56B0F40a671Ad40E0805A091865")
	PancakeV3SmartRouterAddr = common.HexToAddress("0x13f4EA83D0bd40E75C8222255bc855a974568Dd4")
	PancakeV3QuoterV2Addr    = common.HexToAddress("0xB048Bbc1Ee6b733FFfCFb9e9CeF7375518e25997")

	// Ephemeral address used in eth_call stateOverride for zero-deploy atomic simulation
	InspectorSimAddr = common.HexToAddress("0x00000000000000000000000000000000000f1a90")
)

var (
	TopicFlapTokenCreated    = crypto.Keccak256Hash([]byte("TokenCreated(uint256,address,uint256,address,string,string,string)"))
	TopicFlapTokenBought     = crypto.Keccak256Hash([]byte("TokenBought(uint256,address,address,uint256,uint256,uint256,uint256)"))
	TopicFlapTokenSold       = crypto.Keccak256Hash([]byte("TokenSold(uint256,address,address,uint256,uint256,uint256,uint256)"))
	TopicFlapProgressChanged = crypto.Keccak256Hash([]byte("FlapTokenProgressChanged(address,uint256)"))
	TopicFlapLaunchedToDEX   = crypto.Keccak256Hash([]byte("LaunchedToDEX(address,address,uint256,uint256)"))

	// Four.meme TokenManager2 Events (verified live on BSC Mainnet)
	TopicFourMemeTokenCreate    = crypto.Keccak256Hash([]byte("TokenCreate(address,address,uint256,string,string,uint256,uint256,uint256)"))
	TopicFourMemeTokenPurchase  = crypto.Keccak256Hash([]byte("TokenPurchase(address,address,uint256,uint256,uint256,uint256,uint256,uint256)"))
	TopicFourMemeTokenSale      = crypto.Keccak256Hash([]byte("TokenSale(address,address,uint256,uint256,uint256,uint256,uint256,uint256)"))
	TopicFourMemeLiquidityAdded = crypto.Keccak256Hash([]byte("LiquidityAdded(address,uint256,address,uint256)"))

	TopicPancakeV2PairCreated = crypto.Keccak256Hash([]byte("PairCreated(address,address,address,uint256)"))
	TopicPancakeV3PoolCreated = crypto.Keccak256Hash([]byte("PoolCreated(address,address,uint24,int24,address)"))

	TopicERC20Transfer  = crypto.Keccak256Hash([]byte("Transfer(address,address,uint256)"))
	TopicWBNBWithdrawal = crypto.Keccak256Hash([]byte("Withdrawal(address,uint256)"))
)

var (
	FlapPortalABI       abi.ABI
	FourMemeManager2ABI abi.ABI
	FourMemeHelper3ABI  abi.ABI
	FourMemeTaxTokenABI abi.ABI
	PancakeV2FactoryABI abi.ABI
	PancakeV2RouterABI  abi.ABI
	PancakeV3FactoryABI abi.ABI
	PancakeV3RouterABI  abi.ABI
	PancakeV3QuoterABI  abi.ABI
	ERC20ABI            abi.ABI
	InspectorABI        abi.ABI

	SelGetTokenV8 = crypto.Keccak256([]byte("getTokenV8(address)"))[:4]
)

const flapPortalABIJSON = `[
  {"anonymous":false,"inputs":[{"indexed":false,"name":"ts","type":"uint256"},{"indexed":false,"name":"creator","type":"address"},{"indexed":false,"name":"nonce","type":"uint256"},{"indexed":false,"name":"token","type":"address"},{"indexed":false,"name":"name","type":"string"},{"indexed":false,"name":"symbol","type":"string"},{"indexed":false,"name":"meta","type":"string"}],"name":"TokenCreated","type":"event"},
  {"anonymous":false,"inputs":[{"indexed":false,"name":"ts","type":"uint256"},{"indexed":false,"name":"token","type":"address"},{"indexed":false,"name":"buyer","type":"address"},{"indexed":false,"name":"amount","type":"uint256"},{"indexed":false,"name":"eth","type":"uint256"},{"indexed":false,"name":"fee","type":"uint256"},{"indexed":false,"name":"postPrice","type":"uint256"}],"name":"TokenBought","type":"event"},
  {"anonymous":false,"inputs":[{"indexed":false,"name":"ts","type":"uint256"},{"indexed":false,"name":"token","type":"address"},{"indexed":false,"name":"seller","type":"address"},{"indexed":false,"name":"amount","type":"uint256"},{"indexed":false,"name":"eth","type":"uint256"},{"indexed":false,"name":"fee","type":"uint256"},{"indexed":false,"name":"postPrice","type":"uint256"}],"name":"TokenSold","type":"event"},
  {"anonymous":false,"inputs":[{"indexed":false,"name":"token","type":"address"},{"indexed":false,"name":"newProgress","type":"uint256"}],"name":"FlapTokenProgressChanged","type":"event"},
  {"anonymous":false,"inputs":[{"indexed":false,"name":"token","type":"address"},{"indexed":false,"name":"pool","type":"address"},{"indexed":false,"name":"amount","type":"uint256"},{"indexed":false,"name":"eth","type":"uint256"}],"name":"LaunchedToDEX","type":"event"},
  {"inputs":[{"components":[{"name":"inputToken","type":"address"},{"name":"outputToken","type":"address"},{"name":"inputAmount","type":"uint256"}],"name":"params","type":"tuple"}],"name":"quoteExactInput","outputs":[{"name":"outputAmount","type":"uint256"}],"stateMutability":"nonpayable","type":"function"},
  {"inputs":[{"components":[{"name":"inputToken","type":"address"},{"name":"outputToken","type":"address"},{"name":"inputAmount","type":"uint256"},{"name":"minOutputAmount","type":"uint256"},{"name":"permitData","type":"bytes"}],"name":"params","type":"tuple"}],"name":"swapExactInput","outputs":[{"name":"outputAmount","type":"uint256"}],"stateMutability":"payable","type":"function"}
]`

const fourMemeManager2ABIJSON = `[
  {"anonymous":false,"inputs":[{"indexed":false,"name":"creator","type":"address"},{"indexed":false,"name":"token","type":"address"},{"indexed":false,"name":"requestId","type":"uint256"},{"indexed":false,"name":"name","type":"string"},{"indexed":false,"name":"symbol","type":"string"},{"indexed":false,"name":"totalSupply","type":"uint256"},{"indexed":false,"name":"launchTime","type":"uint256"},{"indexed":false,"name":"launchFee","type":"uint256"}],"name":"TokenCreate","type":"event"},
  {"anonymous":false,"inputs":[{"indexed":false,"name":"token","type":"address"},{"indexed":false,"name":"account","type":"address"},{"indexed":false,"name":"price","type":"uint256"},{"indexed":false,"name":"amount","type":"uint256"},{"indexed":false,"name":"cost","type":"uint256"},{"indexed":false,"name":"fee","type":"uint256"},{"indexed":false,"name":"offers","type":"uint256"},{"indexed":false,"name":"funds","type":"uint256"}],"name":"TokenPurchase","type":"event"},
  {"anonymous":false,"inputs":[{"indexed":false,"name":"token","type":"address"},{"indexed":false,"name":"account","type":"address"},{"indexed":false,"name":"price","type":"uint256"},{"indexed":false,"name":"amount","type":"uint256"},{"indexed":false,"name":"cost","type":"uint256"},{"indexed":false,"name":"fee","type":"uint256"},{"indexed":false,"name":"offers","type":"uint256"},{"indexed":false,"name":"funds","type":"uint256"}],"name":"TokenSale","type":"event"},
  {"anonymous":false,"inputs":[{"indexed":false,"name":"base","type":"address"},{"indexed":false,"name":"offers","type":"uint256"},{"indexed":false,"name":"quote","type":"address"},{"indexed":false,"name":"funds","type":"uint256"}],"name":"LiquidityAdded","type":"event"},
  {"inputs":[{"name":"token","type":"address"},{"name":"funds","type":"uint256"},{"name":"minAmount","type":"uint256"}],"name":"buyTokenAMAP","outputs":[],"stateMutability":"payable","type":"function"},
  {"inputs":[{"name":"origin","type":"uint256"},{"name":"token","type":"address"},{"name":"amount","type":"uint256"},{"name":"minFunds","type":"uint256"}],"name":"sellToken","outputs":[],"stateMutability":"nonpayable","type":"function"}
]`

const fourMemeHelper3ABIJSON = `[
  {"inputs":[{"name":"token","type":"address"}],"name":"getTokenInfo","outputs":[{"name":"version","type":"uint256"},{"name":"tokenManager","type":"address"},{"name":"quote","type":"address"},{"name":"lastPrice","type":"uint256"},{"name":"tradingFeeRate","type":"uint256"},{"name":"minTradingFee","type":"uint256"},{"name":"launchTime","type":"uint256"},{"name":"offers","type":"uint256"},{"name":"maxOffers","type":"uint256"},{"name":"funds","type":"uint256"},{"name":"maxFunds","type":"uint256"},{"name":"liquidityAdded","type":"bool"}],"stateMutability":"view","type":"function"},
  {"inputs":[{"name":"token","type":"address"},{"name":"amount","type":"uint256"},{"name":"funds","type":"uint256"}],"name":"tryBuy","outputs":[{"name":"tokenManager","type":"address"},{"name":"quote","type":"address"},{"name":"estimatedAmount","type":"uint256"},{"name":"estimatedCost","type":"uint256"},{"name":"estimatedFee","type":"uint256"},{"name":"amountMsgValue","type":"uint256"},{"name":"amountApproval","type":"uint256"},{"name":"amountFunds","type":"uint256"}],"stateMutability":"view","type":"function"},
  {"inputs":[{"name":"token","type":"address"},{"name":"amount","type":"uint256"}],"name":"trySell","outputs":[{"name":"tokenManager","type":"address"},{"name":"quote","type":"address"},{"name":"funds","type":"uint256"},{"name":"fee","type":"uint256"}],"stateMutability":"view","type":"function"}
]`

const fourMemeTaxTokenABIJSON = `[
  {"inputs":[],"name":"feeRate","outputs":[{"name":"","type":"uint256"}],"stateMutability":"view","type":"function"}
]`

const pancakeV2FactoryJSON = `[
  {"anonymous":false,"inputs":[{"indexed":true,"name":"token0","type":"address"},{"indexed":true,"name":"token1","type":"address"},{"indexed":false,"name":"pair","type":"address"},{"indexed":false,"name":"pairIndex","type":"uint256"}],"name":"PairCreated","type":"event"},
  {"inputs":[{"name":"tokenA","type":"address"},{"name":"tokenB","type":"address"}],"name":"getPair","outputs":[{"name":"pair","type":"address"}],"stateMutability":"view","type":"function"}
]`

const pancakeV2RouterJSON = `[
  {"inputs":[{"name":"amountIn","type":"uint256"},{"name":"path","type":"address[]"}],"name":"getAmountsOut","outputs":[{"name":"amounts","type":"uint256[]"}],"stateMutability":"view","type":"function"},
  {"inputs":[{"name":"amountOutMin","type":"uint256"},{"name":"path","type":"address[]"},{"name":"to","type":"address"},{"name":"deadline","type":"uint256"}],"name":"swapExactETHForTokensSupportingFeeOnTransferTokens","outputs":[],"stateMutability":"payable","type":"function"},
  {"inputs":[{"name":"amountIn","type":"uint256"},{"name":"amountOutMin","type":"uint256"},{"name":"path","type":"address[]"},{"name":"to","type":"address"},{"name":"deadline","type":"uint256"}],"name":"swapExactTokensForETHSupportingFeeOnTransferTokens","outputs":[],"stateMutability":"nonpayable","type":"function"}
]`

const pancakeV3FactoryJSON = `[
  {"anonymous":false,"inputs":[{"indexed":true,"name":"token0","type":"address"},{"indexed":true,"name":"token1","type":"address"},{"indexed":true,"name":"fee","type":"uint24"},{"indexed":false,"name":"tickSpacing","type":"int24"},{"indexed":false,"name":"pool","type":"address"}],"name":"PoolCreated","type":"event"},
  {"inputs":[{"name":"tokenA","type":"address"},{"name":"tokenB","type":"address"},{"name":"fee","type":"uint24"}],"name":"getPool","outputs":[{"name":"pool","type":"address"}],"stateMutability":"view","type":"function"}
]`

const pancakeV3RouterJSON = `[
  {"inputs":[{"components":[{"name":"tokenIn","type":"address"},{"name":"tokenOut","type":"address"},{"name":"fee","type":"uint24"},{"name":"recipient","type":"address"},{"name":"amountIn","type":"uint256"},{"name":"amountOutMinimum","type":"uint256"},{"name":"sqrtPriceLimitX96","type":"uint160"}],"name":"params","type":"tuple"}],"name":"exactInputSingle","outputs":[{"name":"amountOut","type":"uint256"}],"stateMutability":"payable","type":"function"},
  {"inputs":[{"name":"amountMinimum","type":"uint256"},{"name":"recipient","type":"address"}],"name":"unwrapWETH9","outputs":[],"stateMutability":"payable","type":"function"},
  {"inputs":[{"name":"data","type":"bytes[]"}],"name":"multicall","outputs":[{"name":"results","type":"bytes[]"}],"stateMutability":"payable","type":"function"}
]`

const pancakeV3QuoterJSON = `[
  {"inputs":[{"components":[{"name":"tokenIn","type":"address"},{"name":"tokenOut","type":"address"},{"name":"amountIn","type":"uint256"},{"name":"fee","type":"uint24"},{"name":"sqrtPriceLimitX96","type":"uint160"}],"name":"params","type":"tuple"}],"name":"quoteExactInputSingle","outputs":[{"name":"amountOut","type":"uint256"},{"name":"sqrtPriceX96After","type":"uint160"},{"name":"initializedTicksCrossed","type":"uint32"},{"name":"gasEstimate","type":"uint256"}],"stateMutability":"nonpayable","type":"function"}
]`

const erc20JSON = `[
  {"inputs":[],"name":"name","outputs":[{"name":"","type":"string"}],"stateMutability":"view","type":"function"},
  {"inputs":[],"name":"symbol","outputs":[{"name":"","type":"string"}],"stateMutability":"view","type":"function"},
  {"inputs":[],"name":"decimals","outputs":[{"name":"","type":"uint8"}],"stateMutability":"view","type":"function"},
  {"inputs":[],"name":"totalSupply","outputs":[{"name":"","type":"uint256"}],"stateMutability":"view","type":"function"},
  {"inputs":[{"name":"account","type":"address"}],"name":"balanceOf","outputs":[{"name":"","type":"uint256"}],"stateMutability":"view","type":"function"},
  {"inputs":[{"name":"owner","type":"address"},{"name":"spender","type":"address"}],"name":"allowance","outputs":[{"name":"","type":"uint256"}],"stateMutability":"view","type":"function"},
  {"inputs":[{"name":"spender","type":"address"},{"name":"amount","type":"uint256"}],"name":"approve","outputs":[{"name":"","type":"bool"}],"stateMutability":"nonpayable","type":"function"},
  {"inputs":[],"name":"owner","outputs":[{"name":"","type":"address"}],"stateMutability":"view","type":"function"},
  {"inputs":[{"name":"wad","type":"uint256"}],"name":"withdraw","outputs":[],"stateMutability":"nonpayable","type":"function"}
]`

func init() {
	FlapPortalABI = mustParseABI(flapPortalABIJSON)
	FourMemeManager2ABI = mustParseABI(fourMemeManager2ABIJSON)
	FourMemeHelper3ABI = mustParseABI(fourMemeHelper3ABIJSON)
	FourMemeTaxTokenABI = mustParseABI(fourMemeTaxTokenABIJSON)
	PancakeV2FactoryABI = mustParseABI(pancakeV2FactoryJSON)
	PancakeV2RouterABI = mustParseABI(pancakeV2RouterJSON)
	PancakeV3FactoryABI = mustParseABI(pancakeV3FactoryJSON)
	PancakeV3RouterABI = mustParseABI(pancakeV3RouterJSON)
	PancakeV3QuoterABI = mustParseABI(pancakeV3QuoterJSON)
	ERC20ABI = mustParseABI(erc20JSON)
	InspectorABI = mustParseABI(inspectorABIJSON)
}

func mustParseABI(raw string) abi.ABI {
	parsed, err := abi.JSON(strings.NewReader(raw))
	if err != nil {
		panic(fmt.Sprintf("failed to parse embedded ABI: %v", err))
	}
	return parsed
}

func InspectorRuntimeHex() string {
	return strings.TrimSpace(inspectorRuntimeHex)
}

// FlapTokenStateV8 represents the 18-word static return payload of Portal.getTokenV8(address).
type FlapTokenStateV8 struct {
	Status                   uint8
	Reserve                  *big.Int
	CirculatingSupply        *big.Int
	Price                    *big.Int
	TokenVersion             uint8
	DexSupplyThresh          *big.Int
	QuoteToken               common.Address
	NativeToQuoteSwapEnabled bool
	BuyTaxBps                uint64
	SellTaxBps               uint64
	Pool                     common.Address
	Progress                 float64
}

func DecodeFlapTokenStateV8(out []byte) (*FlapTokenStateV8, error) {
	if len(out) < 16*32 {
		return nil, fmt.Errorf("short getTokenV8 output: %d bytes", len(out))
	}
	word := func(i int) []byte { return out[i*32 : (i+1)*32] }
	progBig := new(big.Int).SetBytes(word(15))
	progFloat := WeiToBNB(progBig) // 1e18 == 1.0 (100%)

	return &FlapTokenStateV8{
		Status:                   uint8(new(big.Int).SetBytes(word(0)).Uint64()),
		Reserve:                  new(big.Int).SetBytes(word(1)),
		CirculatingSupply:        new(big.Int).SetBytes(word(2)),
		Price:                    new(big.Int).SetBytes(word(3)),
		TokenVersion:             uint8(new(big.Int).SetBytes(word(4)).Uint64()),
		DexSupplyThresh:          new(big.Int).SetBytes(word(8)),
		QuoteToken:               common.BytesToAddress(word(9)),
		NativeToQuoteSwapEnabled: new(big.Int).SetBytes(word(10)).Uint64() != 0,
		BuyTaxBps:                new(big.Int).SetBytes(word(12)).Uint64(),
		SellTaxBps:               new(big.Int).SetBytes(word(13)).Uint64(),
		Pool:                     common.BytesToAddress(word(14)),
		Progress:                 progFloat,
	}, nil
}

// FourMemeTokenInfo holds the unpacked response of TokenManagerHelper3.getTokenInfo(token).
type FourMemeTokenInfo struct {
	Version        uint64
	TokenManager   common.Address
	Quote          common.Address
	LastPrice      *big.Int
	TradingFeeRate uint64 // in bps (100 = 1%)
	MinTradingFee  *big.Int
	LaunchTime     uint64
	Offers         *big.Int
	MaxOffers      *big.Int
	Funds          *big.Int
	MaxFunds       *big.Int
	LiquidityAdded bool
}

// Progress returns bonding-curve fill progress in [0, 1].
func (info *FourMemeTokenInfo) Progress() float64 {
	if info == nil {
		return 0
	}
	if info.LiquidityAdded {
		return 1.0
	}
	if info.MaxFunds != nil && info.MaxFunds.Sign() > 0 && info.Funds != nil {
		f := WeiToBNB(info.Funds)
		m := WeiToBNB(info.MaxFunds)
		if m > 0 {
			p := f / m
			if p > 1.0 {
				p = 1.0
			}
			return p
		}
	}
	if info.MaxOffers != nil && info.MaxOffers.Sign() > 0 && info.Offers != nil {
		rem := WeiToBNB(info.Offers)
		tot := WeiToBNB(info.MaxOffers)
		if tot > 0 && tot >= rem {
			return (tot - rem) / tot
		}
	}
	return 0
}

func WeiToBNB(wei *big.Int) float64 {
	if wei == nil || wei.Sign() == 0 {
		return 0
	}
	f := new(big.Float).SetInt(wei)
	denom := new(big.Float).SetFloat64(1e18)
	res, _ := new(big.Float).Quo(f, denom).Float64()
	return res
}

func BNBToWei(bnb float64) *big.Int {
	if bnb <= 0 {
		return big.NewInt(0)
	}
	scaled := math.Round(bnb * 1e9)
	v := big.NewInt(int64(scaled))
	return new(big.Int).Mul(v, big.NewInt(1e9))
}
