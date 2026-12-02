#!/usr/bin/env python3
"""
A股严格周线 II 形态选股脚本（GitHub Actions 稳定版，基于 akshare）

筛选规则：
取连续三个自然周的周 K 线（M = 最早一周，I1 = 中间一周，I2 = 最新一周）：
严格 II 条件：M高 > I1高 > I2高 >= I2低 > I1低 > M低 > 0
"""

import os
import smtplib
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import timedelta
from email.mime.text import MIMEText
from pathlib import Path

import akshare as ak
import pandas as pd

# ================= 配置项 =================
ADJUST = "qfq"                # 前复权 "qfq" / 后复权 "hfq" / 不复权 ""
EXCLUDE_ST = True             # 剔除 ST / *ST / 退市股票
EXCLUDE_BJ = False            # 是否剔除北交所股票
ONLY_COMPLETED_WEEKS = False  # True=剔除未收盘当周；False=包含最新一周
STRICT_CALENDAR_WEEKS = True  # True=要求三根周K线严格为连续三个自然周
MAX_WORKERS = 3               # GitHub Actions 海外节点建议 2~3，避免限流
LOOKBACK_DAYS = 60
OUTPUT_DIR = Path("output")
# ==========================================


def get_a_share_universe() -> pd.DataFrame:
    # 新浪一次性分页获取全市场快照，避免访问被 GitHub runner 限流的东方财富/SZSE接口。
    df = ak.stock_zh_a_spot_sina()
    required = {"代码", "名称", "最新价"}
    if df is None or df.empty or not required.issubset(df.columns):
        raise RuntimeError("新浪 A 股列表为空或字段不符合预期")

    df = df[["代码", "名称", "最新价"]].copy()
    df["代码"] = (
        df["代码"].astype(str).str.lower()
        .str.replace(r"^(sh|sz|bj)", "", regex=True).str.zfill(6)
    )
    df["名称"] = df["名称"].astype(str)
    df["最新价"] = pd.to_numeric(df["最新价"], errors="coerce")
    df = df[df["代码"].str.fullmatch(r"\d{6}", na=False)]
    df = df[df["最新价"].notna() & (df["最新价"] > 0)]
    if EXCLUDE_ST:
        df = df[~df["名称"].str.contains(r"ST|退", case=False, na=False)]
    if EXCLUDE_BJ:
        df = df[~df["代码"].str.startswith(("4", "8", "9"))]
    if df.empty:
        raise RuntimeError("过滤后 A 股股票列表为空")
    return df[["代码", "名称"]].reset_index(drop=True)


def is_three_consecutive_calendar_weeks(dates: list[pd.Timestamp]) -> bool:
    mondays = [d - timedelta(days=d.weekday()) for d in dates]
    return (mondays[1] - mondays[0]).days == 7 and (mondays[2] - mondays[1]).days == 7


def check_stock_weekly_ii(
    code: str, name: str, start_str: str, end_str: str, today: pd.Timestamp
) -> dict | None:
    for attempt in range(2):
        try:
            # 腾讯提供日线数据；本地按自然交易周聚合，避免东方财富 Push2 限流。
            market_code = (
                "sh" if code.startswith(("6", "9"))
                else "sz" if code.startswith(("0", "1", "2", "3"))
                else "bj"
            )
            daily = ak.stock_zh_a_hist_tx(
                symbol=f"{market_code}{code}",
                start_date=start_str,
                end_date=end_str,
                adjust=ADJUST,
            )
            if daily is None or daily.empty:
                return None

            required_columns = {"date", "open", "high", "low", "close"}
            if not required_columns.issubset(daily.columns):
                raise RuntimeError(f"腾讯日线字段不完整: {list(daily.columns)}")
            daily["date"] = pd.to_datetime(daily["date"])
            daily = daily.sort_values("date").copy()
            daily["week"] = daily["date"].dt.to_period("W-FRI")
            df = (
                daily.groupby("week", sort=True)
                .agg(
                    日期=("date", "last"),
                    最高=("high", "max"),
                    最低=("low", "min"),
                    收盘=("close", "last"),
                )
                .reset_index(drop=True)
            )
            if len(df) < 3:
                return None

            if ONLY_COMPLETED_WEEKS:
                current_monday = today - timedelta(days=today.weekday())
                if today.weekday() < 4:
                    df = df[df["日期"] < current_monday]
                if len(df) < 3:
                    return None

            last3 = df.tail(3).reset_index(drop=True)
            dates = list(last3["日期"])
            if STRICT_CALENDAR_WEEKS and not is_three_consecutive_calendar_weeks(dates):
                return None

            m_high, m_low = float(last3.loc[0, "最高"]), float(last3.loc[0, "最低"])
            i1_high, i1_low = float(last3.loc[1, "最高"]), float(last3.loc[1, "最低"])
            i2_high, i2_low = float(last3.loc[2, "最高"]), float(last3.loc[2, "最低"])
            i2_close = float(last3.loc[2, "收盘"])

            if m_high > i1_high > i2_high >= i2_low > i1_low > m_low > 0:
                return {
                    "代码": code,
                    "名称": name,
                    "M周日期": dates[0].strftime("%Y-%m-%d"),
                    "M高": round(m_high, 3),
                    "M低": round(m_low, 3),
                    "I1周日期": dates[1].strftime("%Y-%m-%d"),
                    "I1高": round(i1_high, 3),
                    "I1低": round(i1_low, 3),
                    "I2周日期": dates[2].strftime("%Y-%m-%d"),
                    "I2高": round(i2_high, 3),
                    "I2低": round(i2_low, 3),
                    "I2收盘": round(i2_close, 3),
                    "I2振幅%": round((i2_high - i2_low) / i2_low * 100, 2),
                    "收敛比(I2/M)%": round((i2_high - i2_low) / (m_high - m_low) * 100, 2),
                }
            return None
        except Exception as exc:
            if attempt == 0:
                time.sleep(2)
            else:
                print(f"[WARN] {code} {name} 行情获取失败: {type(exc).__name__}: {str(exc)[:160]}")
    return None


def send_email_if_configured(subject: str, body: str) -> None:
    smtp_user = os.getenv("SMTP_USER")
    smtp_pass = os.getenv("SMTP_PASS")
    mail_to = os.getenv("MAIL_TO", smtp_user)
    if not smtp_user or not smtp_pass or not mail_to:
        print("未检测到 SMTP_USER/SMTP_PASS，跳过发送邮件。")
        return

    msg = MIMEText(body, "plain", "utf-8")
    msg["Subject"] = subject
    msg["From"] = smtp_user
    msg["To"] = mail_to
    with smtplib.SMTP_SSL("smtp.gmail.com", 465) as server:
        server.login(smtp_user, smtp_pass)
        server.sendmail(smtp_user, [mail_to], msg.as_string())
    print(f"已发送邮件至 {mail_to}，主题：{subject}")


def main() -> None:
    t0 = time.time()
    today = pd.Timestamp.now(tz="Asia/Shanghai").tz_localize(None).normalize()
    start_str = (today - timedelta(days=LOOKBACK_DAYS)).strftime("%Y%m%d")
    end_str = today.strftime("%Y%m%d")
    run_date = today.strftime("%Y-%m-%d")

    print(f"[{run_date}] 获取 A 股列表...")
    universe = get_a_share_universe()
    print(f"共待扫描 {len(universe)} 只股票（并发={MAX_WORKERS}，复权={ADJUST}）...")

    hits: list[dict] = []
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = [
            executor.submit(
                check_stock_weekly_ii, row["代码"], row["名称"], start_str, end_str, today
            )
            for _, row in universe.iterrows()
        ]
        for idx, future in enumerate(as_completed(futures), 1):
            res = future.result()
            if res:
                hits.append(res)
            if idx % 500 == 0:
                print(f"已扫描 {idx}/{len(universe)}，当前命中 {len(hits)} 只...")

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    result_df = pd.DataFrame(hits)
    if not result_df.empty:
        result_df = result_df.sort_values("收敛比(I2/M)%").reset_index(drop=True)

    result_df.to_csv(OUTPUT_DIR / f"A股周线II选股_{run_date}.csv", index=False, encoding="utf-8-sig")

    if result_df.empty:
        summary = f"【A股周线II选股】{run_date}\n\n今日未筛选出满足严格周线 II 形态的 A 股。"
    else:
        summary = (
            f"【A股周线II选股】{run_date}\n"
            f"条件：连续三个自然周周 K 线，严格满足 M高 > I1高 > I2高 >= I2低 > I1低 > M低 > 0（复权={ADJUST}）\n"
            f"共命中 {len(result_df)} 只股票：\n\n"
            f"{result_df.to_markdown(index=False)}\n"
        )

    (OUTPUT_DIR / f"A股周线II选股_{run_date}.md").write_text(summary, encoding="utf-8")
    print(f"扫描完成，耗时 {time.time() - t0:.1f}s，命中 {len(result_df)} 只。")
    send_email_if_configured(f"【A股周线II选股】{run_date}", summary)


if __name__ == "__main__":
    main()