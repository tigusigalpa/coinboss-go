#!/usr/bin/env python3
"""Regenerate the CoinBoss endpoint services from the machine-readable docs.

Fetch fresh specs first:

    curl -o .meta/openapi.json https://www.coinboss.com/api/meta/openapi
    curl -o .meta/catalog.json https://www.coinboss.com/api/meta/catalog

Usage:

    python scripts/generate.py

Writes one <category>.go per API category into the package root. The files
carry a "Code generated" header — do not edit them by hand.
"""

import json
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OPENAPI = os.path.join(ROOT, ".meta", "openapi.json")
CATALOG = os.path.join(ROOT, ".meta", "catalog.json")

# category id -> (service struct, file name, human title)
CATS = {
    "markets": ("MarketsService", "markets.go", "Markets & Spot"),
    "futures": ("FuturesService", "futures.go", "Futures"),
    "open-interest": ("OpenInterestService", "open_interest.go", "Open Interest"),
    "funding": ("FundingService", "funding.go", "Funding Rates"),
    "long-short": ("LongShortService", "long_short.go", "Long / Short"),
    "liquidations": ("LiquidationsService", "liquidations.go", "Liquidations"),
    "liq-models": ("LiquidationModelsService", "liquidation_models.go", "Liquidation Models"),
    "orderbook": ("OrderBookService", "orderbook.go", "Order Book"),
    "basis": ("BasisService", "basis.go", "Basis & Premium"),
    "exchanges": ("ExchangesService", "exchanges.go", "Exchanges"),
    "etf": ("ETFService", "etf.go", "ETF"),
    "options": ("OptionsService", "options.go", "Options"),
    "cme": ("CMEService", "cme.go", "CME & CFTC"),
    "hyperliquid": ("HyperliquidService", "hyperliquid.go", "Hyperliquid"),
    "stocks": ("StocksService", "stocks.go", "Stocks & RWA"),
    "categories": ("CategoriesService", "categories.go", "Categories"),
    "indices": ("IndicesService", "indices.go", "Indices & Indicators"),
    "onchain": ("OnChainService", "onchain.go", "On-chain"),
    "aggregates": ("AggregatesService", "aggregates.go", "Market Aggregates"),
    "meta": ("MetaService", "meta.go", "Meta & Utilities"),
}

INITIALISMS = {
    "id": "ID", "api": "API", "url": "URL", "uri": "URI", "ip": "IP",
    "ws": "WS", "http": "HTTP", "https": "HTTPS", "json": "JSON",
    "sd": "SD", "oi": "OI", "ls": "LS", "etf": "ETF", "btc": "BTC",
    "eth": "ETH", "cme": "CME", "cftc": "CFTC", "hl": "HL", "iv": "IV",
    "rsi": "RSI", "macd": "MACD", "fx": "FX", "cb": "CB", "kr": "KR",
    "us": "US", "pnl": "PnL", "upnl": "UPnL", "ahr": "AHR", "cbbi": "CBBI",
    "cdri": "CDRI", "cgdi": "CGDI", "mstr": "MSTR", "wbtc": "WBTC",
    "tvl": "TVL", "apr": "APR", "apy": "APY", "nav": "NAV", "aum": "AUM",
    "atm": "ATM", "cot": "COT", "otc": "OTC", "rwa": "RWA", "hype": "HYPE",
    "usdt": "USDT", "usdc": "USDC", "tx": "Tx", "txs": "Txs",
    "txid": "TxID", "addr": "Addr", "ts": "TS", "dex": "DEX", "ath": "ATH",
    "fdv": "FDV", "pcr": "PCR", "ttl": "TTL", "roi": "ROI", "usd": "USD",
    "v2": "V2", "v3": "V3", "p3": "P3", "cm": "CM", "bdc": "BDC",
    "btccmp": "BTCCMP", "s2f": "S2F", "gov": "Gov", "m2": "M2",
    "spx": "SPX", "lth": "LTH", "sth": "STH", "sopr": "SOPR",
    "mvrv": "MVRV", "nupl": "NUPL", "preipo": "PreIPO",
    "pct": "Pct", "ms": "Ms", "ex": "Ex", "liq": "Liq", "vol": "Vol",
    "avg": "Avg", "num": "Num", "src": "Src", "cur": "Cur", "dir": "Dir",
    "dim": "Dim", "cat": "Cat", "desc": "Desc", "winrate": "WinRate",
    "asof": "AsOf", "ema": "EMA", "ma": "MA", "sma": "SMA",
    "mcap": "Mcap", "tradfi": "TradFi", "nft": "NFT", "defi": "DeFi",
    "alt": "Alt", "kline": "Kline", "klines": "Klines", "utc": "UTC",
    "iso": "ISO", "unix": "Unix", "uid": "UID", "evm": "EVM",
    "perp": "Perp", "perf": "Perf", "misc": "Misc", "lang": "Lang",
    "subs": "Subs", "nu": "NU", "sopr": "SOPR", "hodl": "HODL",
    "ahr999": "AHR999", "openapi": "OpenAPI", "maxpain": "MaxPain",
    "coinbase": "Coinbase", "treasuries": "Treasuries",
    "orderbook": "OrderBook", "heatmap": "Heatmap",
}

# token -> Go name when the whole token is <digits><unit> (e.g. 24h -> H24)
DIGIT_UNIT = {"h": "H", "d": "D", "w": "W", "m": "M", "y": "Y", "s": "S", "x": "X"}

# path-prefix tokens dropped from operation ids before camelizing
STRIP_TOKENS = {"p3", "tabs17"}

# leading token stripped when the operation id is in this category
STRIP_CAT_PREFIX = {
    "liquidations": {"liquidations", "liquidation"},
    "stocks": {"liquidations"},
    "options": {"options"},
    "etf": {"etf"},
    "open-interest": {"oi"},
    "long-short": {"ls"},
    "exchanges": {"exchanges"},
    "hyperliquid": {"hl"},
    "indices": {"indices", "indicators"},
    "onchain": {"indicators"},
    "aggregates": {"indicators"},
    "etf": {"etf", "indicators"},
    "meta": {"meta"},
}

# type prefix per category (guarantees globally unique type names)
TYPE_PREFIX = {
    "markets": "Markets", "futures": "Futures", "open-interest": "OpenInterest",
    "funding": "Funding", "long-short": "LongShort", "liquidations": "Liquidations",
    "liq-models": "LiquidationModels", "orderbook": "OrderBook", "basis": "Basis",
    "exchanges": "Exchanges", "etf": "ETF", "options": "Options", "cme": "CME",
    "hyperliquid": "Hyperliquid", "stocks": "Stocks", "categories": "Categories",
    "indices": "Indices", "onchain": "OnChain", "aggregates": "Aggregates",
    "meta": "Meta",
}

# method-name overrides: opId -> exported method name
METHOD_OVERRIDES = {
    "coin-exists": "CoinExists",
    "health": "Health",
    "liquidations": "GetPrints",
    "liquidation-events": "GetTopDays",
    "indicators-ta-macd-coin": "GetMACD",
    "indicators-large-orderbook": "GetLargeOrderbook",
    "exchange-balances-exchange-ex": "GetExchangeBalancesForExchange",
    "tabs17-unlocks": "GetTokenUnlocks",
    "liquidations-tradfi": "GetTradFiLiquidations",
    "sd-oi": "GetSDOpenInterest",
    "sd-ls": "GetSDLongShort",
    "sd-coin": "GetSDCoinBundle",
    "coins-all": "GetAllCoins",
    "coins-search": "SearchCoins",
    "currency-ex-table": "GetCoinExchangeTable",
    "browser-detect": "GetAddressChains",
    "indices-bottom-radar-case-0819": "GetBottomRadarCase0819",
}

# JSON field names whose 'number' type is a unix-ms timestamp
TS_EXACT = {"ts", "now", "asof", "as_of", "timestamp", "first_t", "last_t", "t", "time"}
TS_SUFFIX = ("_ts", "_at", "_time")

# JSON field names whose 'number' type is a count/integer
INT_EXACT = {
    "count", "n", "id", "page", "pages", "total_pages", "offset", "limit",
    "returned", "rank", "height", "confirmations", "decimals", "port",
    "year", "month", "hours",
}
INT_SUFFIX = (
    "_count", "_counts", "_height", "_rank", "_limit", "_offset", "_num",
    "_n", "_pages",
)

DOC_BASE = "https://www.coinboss.com/api-docs/reference/"


def split_tokens(name):
    return [t for t in re.split(r"[_\-\s]+", name) if t != ""]


def token_go(tok):
    """Map a single snake_case token to a CamelCase Go fragment."""
    low = tok.lower()
    if low in INITIALISMS:
        return INITIALISMS[low]
    if tok[0].isdigit():
        m = re.match(r"^(\d+)([a-z]+)$", low)
        if m and m.group(2) in DIGIT_UNIT:
            return DIGIT_UNIT[m.group(2)] + m.group(1)
        # e.g. "0.5" -> N0P5
        return "N" + re.sub(r"[^0-9a-z]", "P", low)
    if low == "s":  # *_s suffix = seconds
        return "Seconds"
    return low[:1].upper() + low[1:]


def go_name(json_name):
    """Convert a JSON field name to an exported Go field name."""
    out = "".join(token_go(t) for t in split_tokens(json_name))
    if not out:
        out = "Value"
    if out[0].isdigit():
        out = "N" + out
    return out


def cleaned_tokens(op_id, cat, path_param_names):
    toks = split_tokens(op_id)
    toks = [t for t in toks if t.lower() not in STRIP_TOKENS]
    toks = [t for t in toks if t.lower() not in path_param_names]
    if toks and toks[0].lower() in STRIP_CAT_PREFIX.get(cat, set()):
        toks = toks[1:]
    return toks


def camel_tokens(toks):
    return "".join(token_go(t) for t in toks)


def method_base(op_id, cat, path_param_names):
    """Method name without the Get prefix."""
    if op_id in METHOD_OVERRIDES:
        m = METHOD_OVERRIDES[op_id]
        return m[3:] if m.startswith("Get") else m
    toks = cleaned_tokens(op_id, cat, path_param_names)
    if not toks:
        toks = [t for t in split_tokens(op_id) if t.lower() not in STRIP_TOKENS]
    return camel_tokens(toks)


def method_name(op_id, cat, path_param_names):
    if op_id in METHOD_OVERRIDES:
        return METHOD_OVERRIDES[op_id]
    return "Get" + method_base(op_id, cat, path_param_names)


# type-base overrides: opId -> type prefix (used verbatim, no cat prefix)
TYPE_OVERRIDES = {
    "exchange-balances-exchange-ex": "ExchangeBalancesForExchange",
}


def type_base(op_id, cat, mbase):
    """Prefix for Params/Response types — globally unique across the package."""
    if op_id in TYPE_OVERRIDES:
        return TYPE_OVERRIDES[op_id]
    tp = TYPE_PREFIX[cat]
    # skip the category prefix when the name already contains it
    if tp.lower() in mbase.lower():
        return mbase
    return tp + mbase


def camel_arg(name):
    n = go_name(name)
    return n[:1].lower() + n[1:]


def is_ts(jname):
    return jname in TS_EXACT or any(jname.endswith(s) for s in TS_SUFFIX)


def is_int(jname):
    return jname in INT_EXACT or any(jname.endswith(s) for s in INT_SUFFIX)


def first_sentence(s):
    s = (s or "").strip().split("\n")[0].strip()
    if not s:
        return "endpoint"
    if s.endswith("."):
        s = s[:-1]
    return s


class FileGen:
    """Generates one Go file for a category."""

    def __init__(self, cat_id, service, title):
        self.cat = cat_id
        self.service = service
        self.title = title
        self.types = []   # named type declarations (source strings)
        self.seen = {}    # name -> schema signature
        self.body = []    # method source chunks
        self.imports = {"context"}

    def sig(self, schema):
        return json.dumps(schema, sort_keys=True)

    def type_for(self, name_hint, jname, schema):
        """Return a Go type expression for a JSON schema."""
        nullable = bool(schema.get("nullable"))
        t = schema.get("type")
        if isinstance(t, list):
            t = next((x for x in t if x != "null"), "object")
            nullable = True

        if t == "array":
            item = schema.get("items", {})
            if item.get("type") == "object" and (
                item.get("properties") or item.get("additionalProperties")
            ):
                inner = self.named_struct(name_hint, item)
            else:
                inner = self.type_for(name_hint + "Item", jname + "_item", item)
            return "[]" + inner

        if t == "object" or (
            t is None and ("properties" in schema or "additionalProperties" in schema)
        ):
            props = schema.get("properties")
            add = schema.get("additionalProperties")
            if props:
                return self.named_struct(name_hint, schema, nullable)
            if isinstance(add, dict) and add:
                if add.get("type") == "object" and (
                    add.get("properties") or add.get("additionalProperties")
                ):
                    return "map[string]" + self.named_struct(name_hint + "Value", add)
                return "map[string]" + self.type_for(name_hint + "Value", jname, add)
            return "map[string]any"

        base = self.scalar_type(jname, schema, t)
        if nullable:
            return "*" + base
        return base

    def scalar_type(self, jname, schema, t):
        if t == "string":
            if schema.get("format") == "decimal":
                return "Decimal"
            return "string"
        if t == "boolean":
            return "bool"
        if t == "integer":
            return "int64"
        if t == "number":
            if is_ts(jname):
                return "UnixMillis"
            if is_int(jname):
                return "int64"
            return "float64"
        return "any"

    def named_struct(self, name_hint, schema, nullable=False):
        """Emit (or reuse) a named struct type for an object schema."""
        sig = self.sig(schema)
        name = name_hint
        if name in self.seen:
            if self.seen[name] == sig:
                return ("*" + name) if nullable else name
            i = 2
            while name + str(i) in self.seen and self.seen[name + str(i)] != sig:
                i += 1
            name += str(i)
            if name in self.seen:
                return ("*" + name) if nullable else name
        self.seen[name] = sig

        props = schema.get("properties") or {}
        desc = (schema.get("description") or "").replace("\n", " ").strip()
        if desc:
            lines = ["// %s: %s" % (name, first_sentence(desc))]
        else:
            lines = ["// %s is a nested block of a response payload." % name]
        lines.append("type %s struct {" % name)
        for jn, jsch in props.items():
            if jn == "success":
                continue
            fname = go_name(jn)
            ftype = self.type_for(name + fname, jn, jsch)
            lines.append('\t%s %s `json:"%s"`' % (fname, ftype, jn))
        lines.append("}")
        self.types.append("\n".join(lines))
        return ("*" + name) if nullable else name

    def param_type(self, schema):
        t = schema.get("type")
        if t == "integer":
            return "int64"
        if t == "number":
            return "float64"
        if t == "boolean":
            return "bool"
        return "string"

    def emit_method(self, ep, op):
        op_id = ep["id"]
        path = ep["path"]  # uses :param syntax
        params = op.get("parameters", [])
        path_params = [p for p in params if p.get("in") == "path"]
        q_required = [p for p in params if p.get("in") == "query" and p.get("required")]
        q_optional = [p for p in params if p.get("in") == "query" and not p.get("required")]

        pp_names = {p["name"].lower() for p in path_params}
        mbase = method_base(op_id, self.cat, pp_names)
        mname = method_name(op_id, self.cat, pp_names)
        base = type_base(op_id, self.cat, mbase)

        args = ["ctx context.Context"]
        argvars = []  # (json name, go var, is_path, go type)
        for p in path_params + q_required:
            vn = camel_arg(p["name"])
            gt = self.param_type(p.get("schema", {}))
            args.append("%s %s" % (vn, gt))
            argvars.append((p["name"], vn, p.get("in") == "path", gt))

        ptype = base + "Params"
        if q_optional:
            args.append("params *" + ptype)

        rtype = base + "Response"
        sig_line = "func (s *%s) %s(%s) (*%s, error) {" % (
            self.service, mname, ", ".join(args), rtype)

        doc = []
        summary = op.get("summary") or ep.get("summary") or ""
        summ = first_sentence(summary)
        # "returns funding-rate history ..." — keep ALL-CAPS words (BTC, ETF)
        first_word = summ.split(" ")[0]
        if not re.sub(r"[^A-Za-z]", "", first_word).isupper():
            summ = summ[:1].lower() + summ[1:]
        doc.append("// %s returns %s." % (mname, summ))
        doc.append("//")
        doc.append("// Endpoint: GET %s" % path)
        if ep.get("ttl_s"):
            doc.append("// Server cache TTL: %ss." % ep["ttl_s"])
        doc.append("// Docs: %s%s" % (DOC_BASE, op_id))
        self.body.append("\n".join(doc))
        self.body.append(sig_line)

        # client-side validation of positional args
        for pname, vn, is_path, gt in argvars:
            if gt == "string":
                self.body.append('\tif %s == "" {' % vn)
                self.body.append('\t\treturn nil, newParamError("%s")' % pname)
                self.body.append("\t}")

        # build the request path expression
        gopath = path
        for pname, vn, is_path, gt in argvars:
            if is_path:
                if gt == "string":
                    gopath = gopath.replace(":" + pname, '"+url.PathEscape(%s)+"' % vn)
                    self.imports.add("net/url")
                else:
                    gopath = gopath.replace(":" + pname, '"+strconv.FormatInt(%s, 10)+"' % vn)
                    self.imports.add("strconv")
        path_lit = '"%s"' % gopath

        need_query = bool(q_required or q_optional)
        if need_query:
            if q_optional:
                self.body.append("\tq, err := encodeQuery(params)")
                self.body.append("\tif err != nil {")
                self.body.append("\t\treturn nil, err")
                self.body.append("\t}")
            else:
                self.body.append("\tq := url.Values{}")
                self.imports.add("net/url")
            for pname, vn, is_path, gt in argvars:
                if is_path:
                    continue
                if gt == "string":
                    self.body.append('\tq.Set("%s", %s)' % (pname, vn))
                elif gt == "int64":
                    self.body.append('\tq.Set("%s", strconv.FormatInt(%s, 10))' % (pname, vn))
                    self.imports.add("strconv")
                else:
                    self.body.append("\tq.Set(\"%s\", strconv.FormatFloat(%s, 'f', -1, 64))" % (pname, vn))
                    self.imports.add("strconv")
            qarg = "q"
        else:
            qarg = "nil"

        self.body.append("\tvar out %s" % rtype)
        self.body.append("\tif err := s.client.get(ctx, %s, %s, &out); err != nil {" % (path_lit, qarg))
        self.body.append("\t\treturn nil, err")
        self.body.append("\t}")
        self.body.append("\treturn &out, nil")
        self.body.append("}")
        self.body.append("")

        if q_optional:
            self.gen_params_type(base, q_optional)
        self.gen_response_type(base, op, ep)

    def gen_params_type(self, base, q_optional):
        name = base + "Params"
        lines = [
            "// %s holds the optional query parameters." % name,
            "type %s struct {" % name,
        ]
        for p in q_optional:
            sch = p.get("schema", {})
            fname = go_name(p["name"])
            ftype = self.param_type(sch)
            comment = (p.get("description") or "").replace("\n", " ").strip()
            extras = []
            if sch.get("enum"):
                extras.append("one of: " + ", ".join(str(x) for x in sch["enum"]))
            if "default" in sch:
                extras.append("default: %s" % sch["default"])
            if comment or extras:
                c = comment
                if extras:
                    c = (c + " " if c else "") + "(" + "; ".join(extras) + ")"
                lines.append("\t// %s" % c)
            lines.append('\t%s %s `url:"%s"`' % (fname, ftype, p["name"]))
        lines.append("}")
        self.types.append("\n".join(lines))

    def gen_response_type(self, base, op, ep):
        resp = op.get("responses", {}).get("200", {})
        sch = resp.get("content", {}).get("application/json", {}).get("schema", {})
        name = base + "Response"
        summary = ep.get("summary") or op.get("summary") or "endpoint"
        if not sch or sch.get("type") != "object" or not sch.get("properties"):
            inner = self.type_for(name + "Data", "data", sch or {"type": "object"})
            self.types.append(
                "// %s is the response: %s.\ntype %s struct {\n\tData %s `json:\"data\"`\n}"
                % (name, first_sentence(summary), name, inner))
            return
        props = sch.get("properties") or {}
        lines = [
            "// %s is the response: %s." % (name, first_sentence(summary)),
            "type %s struct {" % name,
        ]
        for jn, jsch in props.items():
            if jn == "success":
                continue
            fname = go_name(jn)
            ftype = self.type_for(base + fname, jn, jsch)
            lines.append('\t%s %s `json:"%s"`' % (fname, ftype, jn))
        lines.append("}")
        self.types.append("\n".join(lines))


def norm_path(p):
    return re.sub(r":([A-Za-z_][A-Za-z0-9_]*)", r"{\1}", p)


def main():
    openapi = json.load(open(OPENAPI, encoding="utf-8"))
    catalog = json.load(open(CATALOG, encoding="utf-8"))

    cat_eps = {}
    for e in catalog["endpoints"]:
        if e.get("kind") != "http":
            continue
        cat_eps.setdefault(e["cat"], []).append(e)

    total = 0
    for cat_id, eps in sorted(cat_eps.items()):
        if cat_id not in CATS:
            print("WARNING: unknown category", cat_id, file=sys.stderr)
            continue
        service, fname, title = CATS[cat_id]
        g = FileGen(cat_id, service, title)

        for e in eps:
            okey = norm_path(e["path"])
            op = openapi["paths"].get(okey, {}).get("get")
            if op is None:
                print("WARNING: no openapi op for", e["path"], file=sys.stderr)
                op = {"parameters": [], "responses": {}}
            g.emit_method(e, op)
            total += 1

        out = []
        out.append("// Code generated by scripts/generate.py from the CoinBoss API")
        out.append("// catalog and OpenAPI document. DO NOT EDIT.")
        out.append("")
        out.append("package coinboss")
        out.append("")
        out.append("import (")
        for im in sorted(g.imports):
            out.append('\t"%s"' % im)
        out.append(")")
        out.append("")
        out.append("// %s provides access to the CoinBoss %s endpoints." % (service, title))
        out.append("type %s struct{ client *Client }" % service)
        out.append("")
        for chunk in g.body:
            out.append(chunk)
        if g.types:
            out.append("// ---- types ----")
            out.append("")
            for t in g.types:
                out.append(t)
                out.append("")
        with open(os.path.join(ROOT, fname), "w", encoding="utf-8", newline="\n") as f:
            f.write("\n".join(out))
        print("wrote %s (%d endpoints, %d types)" % (fname, len(eps), len(g.types)))

    print("total http endpoints:", total)


if __name__ == "__main__":
    main()
