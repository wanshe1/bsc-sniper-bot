// SPDX-License-Identifier: MIT
pragma solidity ^0.8.20;

interface IERC20Minimal {
    function balanceOf(address account) external view returns (uint256);
}

interface IWBNB {
    function deposit() external payable;
    function withdraw(uint256 wad) external;
    function balanceOf(address account) external view returns (uint256);
}

interface IPancakeRouterV2 {
    function getAmountsOut(uint256 amountIn, address[] calldata path) external view returns (uint256[] memory amounts);
    function swapExactETHForTokensSupportingFeeOnTransferTokens(
        uint256 amountOutMin,
        address[] calldata path,
        address to,
        uint256 deadline
    ) external payable;
    function swapExactTokensForETHSupportingFeeOnTransferTokens(
        uint256 amountIn,
        uint256 amountOutMin,
        address[] calldata path,
        address to,
        uint256 deadline
    ) external;
}

interface IPancakeQuoterV2 {
    struct QuoteExactInputSingleParams {
        address tokenIn;
        address tokenOut;
        uint256 amountIn;
        uint24 fee;
        uint160 sqrtPriceLimitX96;
    }

    function quoteExactInputSingle(QuoteExactInputSingleParams memory params)
        external
        returns (
            uint256 amountOut,
            uint160 sqrtPriceX96After,
            uint32 initializedTicksCrossed,
            uint256 gasEstimate
        );
}

interface IPancakeSmartRouterV3 {
    struct ExactInputSingleParams {
        address tokenIn;
        address tokenOut;
        uint24 fee;
        address recipient;
        uint256 amountIn;
        uint256 amountOutMinimum;
        uint160 sqrtPriceLimitX96;
    }

    function exactInputSingle(ExactInputSingleParams calldata params) external payable returns (uint256 amountOut);
}

/// @title HoneypotInspector
/// @notice Zero-deploy atomic honeypot & buy/sell tax inspector injected via eth_call stateOverride.
contract HoneypotInspector {
    struct SimResult {
        bool canBuy;
        bool canSell;
        uint256 expectedBuyOut;
        uint256 actualBuyOut;
        uint256 expectedSellOut;
        uint256 actualSellOut;
        uint256 buyTaxBps;
        uint256 sellTaxBps;
        uint256 buyGasUsed;
        uint256 sellGasUsed;
        string failReason;
    }

    receive() external payable {}

    function _safeApprove(address token, address spender, uint256 value) internal returns (bool) {
        (bool ok, bytes memory data) = token.call(abi.encodeWithSelector(0x095ea7b3, spender, value));
        return ok && (data.length == 0 || (data.length >= 32 && abi.decode(data, (bool))));
    }

    function inspectV2(
        address router,
        address wbnb,
        address token,
        uint256 buyAmountWei
    ) external returns (SimResult memory res) {
        address[] memory buyPath = new address[](2);
        buyPath[0] = wbnb;
        buyPath[1] = token;

        try IPancakeRouterV2(router).getAmountsOut(buyAmountWei, buyPath) returns (uint256[] memory amounts) {
            res.expectedBuyOut = amounts[1];
        } catch {
            res.failReason = "QUOTE_BUY_FAILED";
            return res;
        }

        if (res.expectedBuyOut == 0) {
            res.failReason = "ZERO_LIQUIDITY";
            return res;
        }

        uint256 tokenBefore = IERC20Minimal(token).balanceOf(address(this));
        uint256 g0 = gasleft();
        try IPancakeRouterV2(router).swapExactETHForTokensSupportingFeeOnTransferTokens{value: buyAmountWei}(
            0,
            buyPath,
            address(this),
            block.timestamp + 300
        ) {
            res.buyGasUsed = g0 - gasleft();
        } catch {
            res.buyGasUsed = g0 - gasleft();
            res.failReason = "BUY_REVERTED";
            return res;
        }

        uint256 tokenAfter = IERC20Minimal(token).balanceOf(address(this));
        if (tokenAfter <= tokenBefore) {
            res.failReason = "ZERO_TOKENS_RECEIVED";
            return res;
        }

        res.canBuy = true;
        res.actualBuyOut = tokenAfter - tokenBefore;
        if (res.expectedBuyOut > res.actualBuyOut) {
            res.buyTaxBps = ((res.expectedBuyOut - res.actualBuyOut) * 10000) / res.expectedBuyOut;
        }

        if (!_safeApprove(token, router, type(uint256).max)) {
            res.failReason = "APPROVE_FAILED";
            return res;
        }

        address[] memory sellPath = new address[](2);
        sellPath[0] = token;
        sellPath[1] = wbnb;

        try IPancakeRouterV2(router).getAmountsOut(res.actualBuyOut, sellPath) returns (uint256[] memory sellAmounts) {
            res.expectedSellOut = sellAmounts[1];
        } catch {
            res.failReason = "QUOTE_SELL_FAILED";
            return res;
        }

        uint256 bnbBefore = address(this).balance;
        uint256 g1 = gasleft();
        try IPancakeRouterV2(router).swapExactTokensForETHSupportingFeeOnTransferTokens(
            res.actualBuyOut,
            0,
            sellPath,
            address(this),
            block.timestamp + 300
        ) {
            res.sellGasUsed = g1 - gasleft();
        } catch {
            res.sellGasUsed = g1 - gasleft();
            res.failReason = "SELL_REVERTED_HONEYPOT";
            return res;
        }

        uint256 bnbAfter = address(this).balance;
        if (bnbAfter <= bnbBefore) {
            res.failReason = "ZERO_BNB_RETURNED";
            return res;
        }

        res.canSell = true;
        res.actualSellOut = bnbAfter - bnbBefore;
        if (res.expectedSellOut > res.actualSellOut) {
            res.sellTaxBps = ((res.expectedSellOut - res.actualSellOut) * 10000) / res.expectedSellOut;
        }
        res.failReason = "OK";
    }

    function inspectV3(
        address smartRouter,
        address quoterV2,
        address wbnb,
        address token,
        uint24 fee,
        uint256 buyAmountWei
    ) external returns (SimResult memory res) {
        try IWBNB(wbnb).deposit{value: buyAmountWei}() {} catch {
            res.failReason = "WBNB_WRAP_FAILED";
            return res;
        }
        if (!_safeApprove(wbnb, smartRouter, type(uint256).max)) {
            res.failReason = "WBNB_APPROVE_FAILED";
            return res;
        }

        try IPancakeQuoterV2(quoterV2).quoteExactInputSingle(
            IPancakeQuoterV2.QuoteExactInputSingleParams({
                tokenIn: wbnb,
                tokenOut: token,
                amountIn: buyAmountWei,
                fee: fee,
                sqrtPriceLimitX96: 0
            })
        ) returns (uint256 quotedOut, uint160, uint32, uint256) {
            res.expectedBuyOut = quotedOut;
        } catch {
            res.failReason = "V3_QUOTE_BUY_FAILED";
            return res;
        }

        if (res.expectedBuyOut == 0) {
            res.failReason = "V3_ZERO_LIQUIDITY";
            return res;
        }

        uint256 tokenBefore = IERC20Minimal(token).balanceOf(address(this));
        uint256 g0 = gasleft();
        try IPancakeSmartRouterV3(smartRouter).exactInputSingle(
            IPancakeSmartRouterV3.ExactInputSingleParams({
                tokenIn: wbnb,
                tokenOut: token,
                fee: fee,
                recipient: address(this),
                amountIn: buyAmountWei,
                amountOutMinimum: 0,
                sqrtPriceLimitX96: 0
            })
        ) returns (uint256) {
            res.buyGasUsed = g0 - gasleft();
        } catch {
            res.buyGasUsed = g0 - gasleft();
            res.failReason = "V3_BUY_REVERTED";
            return res;
        }

        uint256 tokenAfter = IERC20Minimal(token).balanceOf(address(this));
        if (tokenAfter <= tokenBefore) {
            res.failReason = "V3_ZERO_TOKENS";
            return res;
        }

        res.canBuy = true;
        res.actualBuyOut = tokenAfter - tokenBefore;
        if (res.expectedBuyOut > res.actualBuyOut) {
            res.buyTaxBps = ((res.expectedBuyOut - res.actualBuyOut) * 10000) / res.expectedBuyOut;
        }

        if (!_safeApprove(token, smartRouter, type(uint256).max)) {
            res.failReason = "APPROVE_FAILED";
            return res;
        }

        try IPancakeQuoterV2(quoterV2).quoteExactInputSingle(
            IPancakeQuoterV2.QuoteExactInputSingleParams({
                tokenIn: token,
                tokenOut: wbnb,
                amountIn: res.actualBuyOut,
                fee: fee,
                sqrtPriceLimitX96: 0
            })
        ) returns (uint256 quotedSellOut, uint160, uint32, uint256) {
            res.expectedSellOut = quotedSellOut;
        } catch {
            res.failReason = "V3_QUOTE_SELL_FAILED";
            return res;
        }

        uint256 wbnbBefore = IWBNB(wbnb).balanceOf(address(this));
        uint256 g1 = gasleft();
        try IPancakeSmartRouterV3(smartRouter).exactInputSingle(
            IPancakeSmartRouterV3.ExactInputSingleParams({
                tokenIn: token,
                tokenOut: wbnb,
                fee: fee,
                recipient: address(this),
                amountIn: res.actualBuyOut,
                amountOutMinimum: 0,
                sqrtPriceLimitX96: 0
            })
        ) returns (uint256) {
            res.sellGasUsed = g1 - gasleft();
        } catch {
            res.sellGasUsed = g1 - gasleft();
            res.failReason = "V3_SELL_REVERTED_HONEYPOT";
            return res;
        }

        uint256 wbnbAfter = IWBNB(wbnb).balanceOf(address(this));
        if (wbnbAfter <= wbnbBefore) {
            res.failReason = "V3_ZERO_WBNB_RETURNED";
            return res;
        }

        res.canSell = true;
        res.actualSellOut = wbnbAfter - wbnbBefore;
        if (res.expectedSellOut > res.actualSellOut) {
            res.sellTaxBps = ((res.expectedSellOut - res.actualSellOut) * 10000) / res.expectedSellOut;
        }
        res.failReason = "OK";
    }
}
