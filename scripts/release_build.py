"""
Build parquet storage + create GitHub Release.
Called from GitHub Actions workflow.
"""
import os, sys, json, glob, time, zipfile, shutil, urllib.request, urllib.error
import pandas as pd

# ---- Config ----
TOKEN = os.environ.get("GH_TOKEN", "")
REPO = os.environ.get("GITHUB_REPOSITORY", "")
TODAY = time.strftime("%Y%m%d")
TAG = f"v{TODAY}"

def api(path, method="GET", data=None, upload=None):
    url = f"https://api.github.com/repos/{REPO}{path}"
    body = json.dumps(data).encode() if data else None
    headers = {"Authorization": f"Bearer {TOKEN}", "Accept": "application/vnd.github+json"}
    if upload:
        url = (upload["base"].split("{")[0]) + f"?name={upload['name']}"
        headers["Content-Type"] = "application/zip"
        body = open(upload["file"], "rb").read()
    elif data:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=body, headers=headers, method=method)
    try:
        resp = urllib.request.urlopen(req)
        raw = resp.read()
        if not raw:
            return None  # 204 No Content
        return json.loads(raw)
    except urllib.error.HTTPError as e:
        print(f"  HTTP {e.code} on {path[:60]}")
        try: print(f"  {e.read().decode()[:200]}")
        except: pass
        return None

# ---- 1. 收集原始 parquet ----
raw_files = sorted(glob.glob("data/*.parquet"))
n_files = len(raw_files)
print(f"=== Raw parquet: {n_files} files ===")

rows = []
dfs_individual = {}
dfs_by_year = {}

for p in raw_files:
    try:
        df = pd.read_parquet(p)
        sym = os.path.basename(p).replace(".parquet", "")
        last, first = df.iloc[-1], df.iloc[0]
        rows.append({"symbol": sym, "rows": len(df),
            "first_date": str(first["date"]), "last_date": str(last["date"]),
            "latest_close": float(last["close"]), "latest_vol": float(last["vol"])})
        dfs_individual[sym] = df
        df2 = df.copy()
        df2["year"] = pd.to_datetime(df2["date"]).dt.year
        for yr, grp in df2.groupby("year"):
            if yr not in dfs_by_year: dfs_by_year[yr] = []
            grp_c = grp.drop(columns=["year"])
            grp_c.insert(0, "symbol", sym)
            dfs_by_year[yr].append(grp_c)
    except Exception as e:
        rows.append({"symbol": os.path.basename(p), "error": str(e)})

s = pd.DataFrame(rows)
s.to_csv("summary.csv", index=False)
if "first_date" in s.columns:
    print(s.head(10).to_string(index=False))
    if len(s) > 10: print(f"  ... +{len(s)-10} more")
total_rows = int(s["rows"].sum()) if "rows" in s.columns else 0
print(f"\n=== {n_files} stocks, {total_rows} rows, {len(dfs_by_year)} years ===")
print(f"  date range: {s['first_date'].min()} ~ {s['last_date'].max()}")

# ---- 2. 写三层存储 ----
print("\n=== Writing 3-tier storage ===")
out = "release_data"
shutil.rmtree(out, ignore_errors=True)
os.makedirs(f"{out}/individual", exist_ok=True)
os.makedirs(f"{out}/by_year", exist_ok=True)

# 2a. individual (每只独立, 无 symbol 列)
for sym, df in dfs_individual.items():
    df.to_parquet(f"{out}/individual/{sym}.parquet", index=False, compression="zstd")
print(f"  individual/: {len(dfs_individual)} files (每只独立)")

# 2b. by_year (含 symbol 列)
for yr in sorted(dfs_by_year.keys()):
    merged = pd.concat(dfs_by_year[yr], ignore_index=True)
    merged.to_parquet(f"{out}/by_year/{yr}.parquet", index=False, compression="zstd")
print(f"  by_year/: {len(dfs_by_year)} files ({min(dfs_by_year.keys())}~{max(dfs_by_year.keys())})")

# 2c. merged_all (全市场大表, 含 symbol 列)
merged_all = None
if dfs_individual:
    all_dfs = []
    for sym, df in dfs_individual.items():
        df2 = df.copy()
        df2.insert(0, "symbol", sym)
        all_dfs.append(df2)
    merged_all = pd.concat(all_dfs, ignore_index=True)
    merged_all.to_parquet(f"{out}/merged_all.parquet", index=False, compression="zstd")
    mb = os.path.getsize(f"{out}/merged_all.parquet") / 1024 / 1024
    print(f"  merged_all.parquet: {mb:.1f} MB")

# ---- 3. 打包 zip ----
zip_path = "stock_data_all.zip"
if os.path.exists(zip_path): os.remove(zip_path)

with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
    for sym, df in dfs_individual.items():
        tmp = f"_ind_{sym}.parquet"
        df.to_parquet(tmp, index=False, compression="zstd")
        zf.write(tmp, f"individual/{sym}.parquet")
        os.remove(tmp)
    for yr in sorted(dfs_by_year.keys()):
        zf.write(f"{out}/by_year/{yr}.parquet", f"by_year/{yr}.parquet")
    if merged_all is not None:
        zf.write(f"{out}/merged_all.parquet", "merged_all.parquet")
    zf.write("summary.csv")
    meta = {
        "generated": TODAY,
        "stocks": n_files,
        "rows": total_rows,
        "years": sorted(dfs_by_year.keys()),
        "fields": ["symbol", "date", "open", "high", "low", "close",
                   "vol", "amount", "inner_vol", "outer_vol", "neutral_vol"],
        "storage": {
            "individual/shXXXXXX.parquet": "per-stock, original fields, no symbol col",
            "by_year/YYYY.parquet": "per-year partition, includes symbol col",
            "merged_all.parquet": "all stocks merged, includes symbol col",
        },
        "read_examples": [
            "import pandas as pd; df = pd.read_parquet('merged_all.parquet')",
            "df = pd.read_parquet('individual/sh600519.parquet')",
            "import zipfile, io; zf=zipfile.ZipFile('stock_data_all.zip'); df=pd.read_parquet(io.BytesIO(zf.read('merged_all.parquet')))",
        ],
        "notes": [
            "北交所(约359只)已跳过, --with-bj 可强制包含",
            "inner_vol/outer_vol/neutral_vol 可能为 NaN (未取分笔时)",
        ],
    }
    with open("_meta.json", "w") as f: json.dump(meta, f, indent=2, ensure_ascii=False)
    zf.write("_meta.json")
    if os.path.exists("run.log"): zf.write("run.log")

zip_mb = os.path.getsize(zip_path) / 1024 / 1024
print(f"\n=== zip: stock_data_all.zip ({zip_mb:.1f} MB) ===")

# ---- 4. GitHub Release ----
print(f"\n=== GitHub Release {TAG} ===")

old = api(f"/releases/tags/{TAG}")
if old:
    print(f"  replacing old release {TAG}...")
    for a in old.get("assets", []): api(f"/releases/assets/{a['id']}", "DELETE")
    api(f"/releases/{old['id']}", "DELETE")
    time.sleep(2)

body = f"""## A股日K数据 {TODAY}

**{n_files} 只股票 × 全历史（最早上市日 → 今日）**
{total_rows:,} 行数据  |  {len(dfs_by_year)} 年  |  {s['first_date'].min()} ~ {s['last_date'].max()}

### 三种存储格式

| 路径 | 格式 | 用途 |
|------|------|------|
| individual/sh600519.parquet | 每只独立, 无 symbol 列 | 单只股票回测 |
| by_year/2024.parquet | 按年分区, 含 symbol | 全市场年度扫描 |
| merged_all.parquet | 全市场合并大表, 含 symbol | 一次性读全部 |

### 字段

symbol (sh600519/sz000001) | date | open/high/low/close | vol | amount | inner_vol/outer_vol/neutral_vol

### 读取示例

\`\`\`python
import pandas as pd
df = pd.read_parquet('merged_all.parquet')
print(df[df['symbol']=='sh600519'].tail())

# 直接从 zip 读
import zipfile, io
zf = zipfile.ZipFile('stock_data_all.zip')
df = pd.read_parquet(io.BytesIO(zf.read('merged_all.parquet')))
\`\`\`

⚠️ 北交所约 359 只已跳过 | inner/outer/neutral 可能 NaN
📅 工作日 18:05 北京时间自动增量更新
📊 数据源: 通达信 MAC 通道 (pytdxdata)
"""

release = api("/releases", "POST", {
    "tag_name": TAG,
    "name": f"A股日K数据 {TODAY} ({n_files}只 × 全历史)",
    "body": body,
    "draft": False, "prerelease": False,
})

if not release:
    print("❌ create release failed")
    sys.exit(1)

base = release["upload_url"]
print(f"  release id={release['id']}")

asset = api("", "POST", upload={"base": base, "file": zip_path, "name": "stock_data_all.zip"})
if asset and "browser_download_url" in asset:
    print(f"\n{'='*60}")
    print(f"🎉 RELEASE PUBLISHED!")
    print(f"  🏷️  Tag: {TAG}")
    print(f"  📦 Download: {asset['browser_download_url']}")
    print(f"  🎯 Page: https://github.com/{REPO}/releases/tag/{TAG}")
    print(f"{'='*60}")
else:
    print(f"❌ upload failed: {asset}")

shutil.rmtree(out, ignore_errors=True)
