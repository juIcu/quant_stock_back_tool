"""板块 / 赛道数据服务。

用途：给选股 / 搜索结果补充"这个标的属于哪个行业板块、哪些概念赛道"
（例如半导体、创新药、机器人），最终拼成列表里的 ``board_text`` 字段。

数据源策略（顺序由 config.boards.prefer_em 决定）：
1. 东方财富行业 / 概念板块：最全，但 push2 接口请求过多会被临时限流；
2. 新浪板块：行业板块 49 个 + 概念板块（按关键词筛选后取成分），接口稳定，作为兜底。

刷新结果整表写入 board_member，选股时按 symbol 批量读取。
板块数据属于"锦上添花"：任何失败只影响这一列展示，不影响选股主流程。
"""
from __future__ import annotations

import random
import threading
import time
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional

import akshare as ak
import pandas as pd
from sqlalchemy import bindparam, text

from ..config import settings
from ..database import engine, session_scope
from ..models import BoardMember
from .crawler import _normalize_code, _pick_col

ProgressCb = Optional[Callable[[int, int, str], None]]

INDUSTRY = "industry"
CONCEPT = "concept"

# 配置缺省时的兜底关键词（用户可在 config.yaml 的 boards 段覆盖）
_DEFAULT_CONCEPT_KEYWORDS = [
    "创新药", "医药", "医疗", "生物", "疫苗", "CXO", "CRO",
    "半导体", "芯片", "集成电路", "消费电子", "电子",
    "机器人", "智能机器", "人工智能", "算力", "软件", "信创", "信息安全",
    "5G", "通信", "汽车", "新能源", "光伏", "储能", "锂电池", "电池", "风电",
    "军工", "国防", "航空", "航天", "低空", "卫星", "稀土", "黄金",
    "白酒", "食品", "消费", "家电", "农业", "养殖", "游戏", "传媒",
]

_DEFAULT_NAME_KEYWORDS = [
    "创新药", "医药", "医疗", "生物", "疫苗", "半导体", "芯片", "集成电路",
    "机器人", "人工智能", "算力", "软件", "信创", "通信", "5G", "消费电子", "电子",
    "新能源", "光伏", "储能", "电池", "锂电", "风电", "核电", "汽车",
    "军工", "国防", "航空", "航天", "低空", "卫星", "稀土", "黄金", "有色",
    "煤炭", "石油", "化工", "钢铁", "银行", "证券", "保险", "金融",
    "红利", "低波", "消费", "家电", "白酒", "食品", "农业", "养殖",
    "游戏", "传媒", "港股", "恒生", "纳斯达克", "标普", "中概",
    "创业板", "科创板", "科创50", "沪深300", "中证500", "中证1000", "原油", "国债",
]

# 证监会行业门类名称较长（如"计算机、通信和其他电子设备制造业"），
# 展示时压缩成短标签；新浪行业板块（49 个）已经覆盖的标的优先用新浪的短名称。
_CSRC_SHORT_INDUSTRY = {
    "农业": "农业",
    "林业": "林业",
    "畜牧业": "畜牧",
    "渔业": "渔业",
    "农、林、牧、渔服务业": "农林牧渔",
    "煤炭开采和洗选业": "煤炭",
    "石油和天然气开采业": "石油",
    "黑色金属矿采选业": "黑色金属矿",
    "有色金属矿采选业": "有色金属矿",
    "非金属矿采选业": "非金属矿",
    "开采辅助活动": "采矿服务",
    "农副食品加工业": "食品加工",
    "食品制造业": "食品",
    "酒、饮料和精制茶制造业": "食品饮料",
    "纺织业": "纺织",
    "纺织服装、服饰业": "纺织服装",
    "皮革、毛皮、羽毛及其制品和制鞋业": "皮革制鞋",
    "木材加工和木、竹、藤、棕、草制品业": "木材加工",
    "家具制造业": "家具",
    "造纸和纸制品业": "造纸",
    "印刷和记录媒介复制业": "印刷",
    "文教、工美、体育和娱乐用品制造业": "文教用品",
    "石油加工、炼焦和核燃料加工业": "石化",
    "化学原料和化学制品制造业": "化工",
    "医药制造业": "医药制造",
    "化学纤维制造业": "化纤",
    "橡胶和塑料制品业": "橡塑",
    "非金属矿物制品业": "建材",
    "黑色金属冶炼和压延加工业": "钢铁",
    "有色金属冶炼和压延加工业": "有色金属",
    "金属制品业": "金属制品",
    "通用设备制造业": "通用设备",
    "专用设备制造业": "专用设备",
    "汽车制造业": "汽车制造",
    "铁路、船舶、航空航天和其他运输设备制造业": "交运设备",
    "电气机械和器材制造业": "电气设备",
    "计算机、通信和其他电子设备制造业": "电子/通信",
    "仪器仪表制造业": "仪器仪表",
    "其他制造业": "其他制造",
    "废弃资源综合利用业": "资源回收",
    "金属制品、机械和设备修理业": "设备维修",
    "电力、热力生产和供应业": "电力",
    "燃气生产和供应业": "燃气",
    "水的生产和供应业": "水务",
    "房屋建筑业": "房建",
    "土木工程建筑业": "建筑",
    "建筑安装业": "建筑安装",
    "建筑装饰和其他建筑业": "建筑装饰",
    "批发业": "批发",
    "零售业": "零售",
    "铁路运输业": "铁路运输",
    "道路运输业": "公路运输",
    "水上运输业": "水上运输",
    "航空运输业": "航空运输",
    "装卸搬运和运输代理业": "运输代理",
    "仓储业": "仓储",
    "邮政业": "邮政",
    "住宿业": "住宿",
    "餐饮业": "餐饮",
    "电信、广播电视和卫星传输服务": "通信",
    "互联网和相关服务": "互联网",
    "软件和信息技术服务业": "软件服务",
    "货币金融服务": "银行",
    "资本市场服务": "证券",
    "保险业": "保险",
    "其他金融业": "金融",
    "房地产业": "房地产",
    "租赁业": "租赁",
    "商务服务业": "商务服务",
    "研究和试验发展": "研发服务",
    "专业技术服务业": "专业服务",
    "科技推广和应用服务业": "科技服务",
    "水利管理业": "水利",
    "生态保护和环境治理业": "环保",
    "公共设施管理业": "公共设施",
    "机动车、电子产品和日用产品修理业": "维修服务",
    "教育": "教育",
    "卫生": "医疗",
    "社会工作": "社会工作",
    "新闻和出版业": "出版",
    "广播、电视、电影和影视录音制作业": "影视",
    "文化艺术业": "文化艺术",
    "体育": "体育",
    "综合": "综合",
}


class BoardService:
    """板块数据采集 / 缓存 / 标注。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._last_summary: Dict[str, Any] = {}

    # ------------------------------------------------------------------
    # 对外接口
    # ------------------------------------------------------------------
    def stale(self) -> bool:
        """板块数据是否过期（库里没有数据，或最后更新时间超过 refresh_days）。"""
        if not settings.get("boards.enabled", True):
            return False
        try:
            with engine.connect() as conn:
                last = conn.execute(text("SELECT MAX(updated_at) FROM board_member")).scalar()
        except Exception:  # noqa: BLE001 - 表还没建好时按"过期"处理
            return True
        if not last:
            return True
        try:
            last_dt = pd.to_datetime(last).to_pydatetime()
        except Exception:  # noqa: BLE001
            return True
        refresh_days = max(1, int(settings.get("boards.refresh_days", 7)))
        return (datetime.now() - last_dt).days >= refresh_days

    def refresh(self, force: bool = False, progress_cb: ProgressCb = None) -> Dict[str, Any]:
        """采集并整表替换板块数据。已有刷新在跑时直接跳过。"""
        if not settings.get("boards.enabled", True):
            return {"ok": False, "skipped": True, "message": "板块数据采集已关闭"}
        if not self._lock.acquire(blocking=False):
            return {"ok": True, "skipped": True, "message": "板块数据正在刷新，请稍后"}
        started = time.time()
        try:
            if not force and not self.stale():
                return {
                    "ok": True, "cached": True, "rows": self._count_rows(),
                    "message": "板块数据未过期，复用缓存",
                }

            rows: List[Dict[str, Any]] = []
            errors: List[str] = []
            source = ""
            order = ["em", "sina"] if settings.get("boards.prefer_em", True) else ["sina", "em"]
            for name in order:
                try:
                    rows = self._fetch_em(progress_cb) if name == "em" else self._fetch_sina(progress_cb)
                    if rows:
                        source = "eastmoney" if name == "em" else "sina"
                        break
                except Exception as exc:  # noqa: BLE001 - 单个数据源失败继续尝试下一个
                    errors.append(f"{name}: {exc}")
                    print(f"[boards] 数据源 {name} 失败: {exc}")
                    rows = []

            if not rows:
                self._last_summary = {"ok": False, "errors": errors,
                                      "message": "所有板块数据源均不可用"}
                return self._last_summary

            saved = self._save(rows, source)
            summary = {
                "ok": True,
                "source": source,
                "rows": saved,
                "symbols": len({row["symbol"] for row in rows}),
                "elapsed_seconds": round(time.time() - started, 1),
                "errors": errors,
                "refreshed_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            }
            self._last_summary = summary
            print(f"[boards] 板块数据更新完成: source={source}, rows={saved}, "
                  f"symbols={summary['symbols']}, elapsed={summary['elapsed_seconds']}s")
            return summary
        finally:
            self._lock.release()

    def board_map(self, symbols: List[str]) -> Dict[str, Dict[str, Any]]:
        """批量读取 {symbol: {"industry": ..., "concepts": [...]}}。"""
        wanted = [str(s).strip() for s in symbols if str(s).strip()]
        if not wanted:
            return {}
        sql = text(
            "SELECT symbol, board_type, board_name FROM board_member WHERE symbol IN :symbols"
        ).bindparams(bindparam("symbols", expanding=True))

        result: Dict[str, Dict[str, Any]] = {}
        with engine.connect() as conn:
            for start in range(0, len(wanted), 800):
                chunk = list(dict.fromkeys(wanted[start:start + 800]))
                for symbol, board_type, board_name in conn.execute(sql, {"symbols": chunk}):
                    item = result.setdefault(symbol, {"industry": "", "concepts": []})
                    if board_type == INDUSTRY:
                        item["industry"] = board_name
                    elif board_type == CONCEPT and board_name not in item["concepts"]:
                        item["concepts"].append(board_name)
        return result

    def annotate_items(self, items: List[Dict[str, Any]]) -> None:
        """给列表项补充 board / concepts / board_text 字段（就地修改）。"""
        if not items:
            return
        mapping = self.board_map([str(item.get("symbol", "")) for item in items])
        max_concepts = max(1, int(settings.get("boards.max_concepts_per_symbol", 2)))

        for item in items:
            symbol = str(item.get("symbol", ""))
            info = mapping.get(symbol, {})
            industry = str(info.get("industry") or "")
            concepts = list(info.get("concepts") or [])

            # 名称关键字（主要覆盖 ETF，如"半导体ETF"、"机器人ETF"）
            themes = self._name_themes(str(item.get("name", "")))
            for theme in themes:
                if theme != industry and theme not in concepts:
                    concepts.append(theme)
            if not industry and themes:
                industry = themes[0]

            parts: List[str] = []
            if industry:
                parts.append(industry)
            for concept in concepts:
                if concept != industry and concept not in parts:
                    parts.append(concept)
                if len(parts) >= 1 + max_concepts:
                    break

            item["board"] = industry
            item["concepts"] = concepts[:max_concepts]
            item["board_text"] = " · ".join(parts) if parts else "—"

    # ------------------------------------------------------------------
    # 东方财富（最全，可能被 push2 限流）
    # ------------------------------------------------------------------
    def _fetch_em(self, progress_cb: ProgressCb = None) -> List[Dict[str, Any]]:
        industry_df = ak.stock_board_industry_name_em()
        name_col = _pick_col(industry_df, "板块名称", "名称")
        if name_col is None:
            raise RuntimeError("东财行业板块列表缺少名称列")
        industries = [str(v).strip() for v in industry_df[name_col].tolist() if str(v).strip()]

        concept_df = ak.stock_board_concept_name_em()
        concept_col = _pick_col(concept_df, "板块名称", "名称")
        if concept_col is None:
            raise RuntimeError("东财概念板块列表缺少名称列")
        keywords = self._concept_keywords()
        concepts = [
            str(v).strip() for v in concept_df[concept_col].tolist()
            if str(v).strip() and any(k in str(v) for k in keywords)
        ]

        total = len(industries) + len(concepts)
        done = 0
        rows: List[Dict[str, Any]] = []
        for name in industries:
            detail = ak.stock_board_industry_cons_em(symbol=name)
            rows.extend(self._cons_rows(detail, INDUSTRY, name))
            done += 1
            self._report(progress_cb, done, total, f"东财行业板块 {done}/{total}")
            time.sleep(self._delay())
        for name in concepts:
            detail = ak.stock_board_concept_cons_em(symbol=name)
            rows.extend(self._cons_rows(detail, CONCEPT, name))
            done += 1
            self._report(progress_cb, done, total, f"东财概念板块 {done}/{total}")
            time.sleep(self._delay())
        return rows

    # ------------------------------------------------------------------
    # 新浪（行业 49 + 概念关键词筛选，稳定兜底）
    # ------------------------------------------------------------------
    def _fetch_sina(self, progress_cb: ProgressCb = None) -> List[Dict[str, Any]]:
        friendly = self._sina_sector_list("新浪行业")
        formal = self._sina_sector_list("行业")
        concepts = self._sina_concept_list()

        total = len(friendly) + len(formal) + len(concepts)
        done = 0
        rows: List[Dict[str, Any]] = []
        covered = set()

        # 1) 新浪行业（短名称、可读性好），记录已覆盖的标的
        for label, name in friendly:
            block = self._safe_sector_detail(label, name, INDUSTRY)
            rows.extend(block)
            covered.update(item["symbol"] for item in block)
            done += 1
            self._report(progress_cb, done, total, f"新浪行业板块 {done}/{total}")
            time.sleep(self._delay())

        # 2) 证监会行业门类（覆盖约 97% 的A股），只补充新浪行业没覆盖的标的，名称压缩
        for label, name in formal:
            short_name = self._short_industry(name)
            for item in self._safe_sector_detail(label, name, INDUSTRY):
                if item["symbol"] in covered:
                    continue
                item["board_name"] = short_name
                rows.append(item)
            done += 1
            self._report(progress_cb, done, total, f"证监会行业板块 {done}/{total}")
            time.sleep(self._delay())

        # 3) 概念板块（按配置关键词筛选）
        for label, name in concepts:
            rows.extend(self._safe_sector_detail(label, name, CONCEPT))
            done += 1
            self._report(progress_cb, done, total, f"新浪概念板块 {done}/{total}")
            time.sleep(self._delay())

        if not rows:
            raise RuntimeError("新浪板块成分全部获取失败")
        return rows

    def _sina_sector_list(self, indicator: str) -> List[tuple]:
        spot = ak.stock_sector_spot(indicator=indicator)
        label_col = _pick_col(spot, "label")
        name_col = _pick_col(spot, "板块", "名称")
        if label_col is None or name_col is None:
            raise RuntimeError(f"新浪{indicator}板块列表缺少 label/板块 列")
        return [
            (str(row[label_col]).strip(), str(row[name_col]).strip())
            for _, row in spot.iterrows() if str(row[name_col]).strip()
        ]

    def _sina_concept_list(self) -> List[tuple]:
        keywords = self._concept_keywords()
        return [
            (label, name) for label, name in self._sina_sector_list("概念")
            if any(keyword in name for keyword in keywords)
        ]

    @staticmethod
    def _safe_sector_detail(label: str, name: str, board_type: str) -> List[Dict[str, Any]]:
        try:
            detail = ak.stock_sector_detail(sector=label)
        except Exception as exc:  # noqa: BLE001 - 单个板块失败不影响其它板块
            print(f"[boards] 新浪板块 {name}({label}) 获取失败: {exc}")
            return []
        return BoardService._cons_rows(detail, board_type, name)

    @staticmethod
    def _short_industry(name: str) -> str:
        return _CSRC_SHORT_INDUSTRY.get(name) or name[:10]

    # ------------------------------------------------------------------
    # 内部工具
    # ------------------------------------------------------------------
    @staticmethod
    def _cons_rows(detail: pd.DataFrame, board_type: str, board_name: str) -> List[Dict[str, Any]]:
        """把成分股 DataFrame 统一成待入库的字典行。"""
        if detail is None or detail.empty:
            return []
        code_col = _pick_col(detail, "代码", "code", "symbol", "股票代码")
        if code_col is None:
            return []
        rows = []
        for value in detail[code_col].tolist():
            symbol = _normalize_code(value)
            if len(symbol) == 6:
                rows.append({"symbol": symbol, "board_type": board_type, "board_name": board_name})
        return rows

    def _save(self, rows: List[Dict[str, Any]], source: str) -> int:
        """整表替换（板块属于低频快照数据，直接删旧插新最简单可靠）。"""
        dedup: Dict[tuple, Dict[str, Any]] = {}
        for row in rows:
            key = (row["symbol"], row["board_type"], row["board_name"])
            if key not in dedup:
                dedup[key] = {**row, "source": source}
        payload = list(dedup.values())

        with session_scope() as db:
            db.query(BoardMember).delete(synchronize_session=False)
            for start in range(0, len(payload), 2000):
                db.bulk_insert_mappings(BoardMember, payload[start:start + 2000])
        return len(payload)

    def _count_rows(self) -> int:
        with engine.connect() as conn:
            return int(conn.execute(text("SELECT COUNT(*) FROM board_member")).scalar() or 0)

    def _concept_keywords(self) -> List[str]:
        raw = settings.get("boards.concept_keywords", None)
        if isinstance(raw, list) and raw:
            return [str(k) for k in raw if str(k).strip()]
        return _DEFAULT_CONCEPT_KEYWORDS

    def _name_keywords(self) -> List[str]:
        raw = settings.get("boards.name_keywords", None)
        if isinstance(raw, list) and raw:
            return [str(k) for k in raw if str(k).strip()]
        return _DEFAULT_NAME_KEYWORDS

    def _name_themes(self, name: str) -> List[str]:
        if not name:
            return []
        return [k for k in self._name_keywords() if k in name]

    @staticmethod
    def _delay() -> float:
        """板块接口之间留点间隔，降低被限流概率。"""
        return random.uniform(0.15, 0.35)

    @staticmethod
    def _report(progress_cb: ProgressCb, done: int, total: int, message: str) -> None:
        if progress_cb:
            progress_cb(done, total, message)


board_service = BoardService()


def ensure_boards_async() -> None:
    """服务启动时后台补齐板块数据（不阻塞启动，也不影响选股主流程）。"""
    if not settings.get("boards.enabled", True):
        return

    def worker() -> None:
        try:
            if board_service.stale():
                board_service.refresh()
        except Exception as exc:  # noqa: BLE001
            print(f"[boards] 后台刷新失败: {exc}")

    threading.Thread(target=worker, daemon=True, name="board-refresh").start()
