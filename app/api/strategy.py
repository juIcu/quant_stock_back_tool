"""选股方案管理接口。"""
from __future__ import annotations

import json

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.orm import Session

from ..database import get_db
from ..models import StrategyConfig
from ..schemas import StrategySaveRequest, model_to_dict
from ..utils import json_safe

router = APIRouter(prefix="/strategy", tags=["策略管理"])


def ok(data=None, message: str = "ok") -> dict:
    return {"code": 0, "message": message, "data": json_safe(data)}


@router.post("/save", summary="保存选股方案（同 id 或同 name 覆盖）")
def save_strategy(req: StrategySaveRequest, db: Session = Depends(get_db)):
    name = req.name.strip()
    if not name:
        raise HTTPException(status_code=400, detail="方案名称不能为空")

    strategy = None
    if req.id:
        strategy = db.get(StrategyConfig, req.id)
    if strategy is None:
        strategy = db.query(StrategyConfig).filter(StrategyConfig.name == name).first()

    payload = {
        "name": name,
        "description": req.description or "",
        "logic": "OR" if str(req.logic).upper() == "OR" else "AND",
        "conditions": json.dumps([model_to_dict(c) for c in req.conditions], ensure_ascii=False),
        "trend_params": json.dumps(req.trend_params or {}, ensure_ascii=False),
        "weights": json.dumps(req.weights or {}, ensure_ascii=False),
    }

    if strategy is None:
        strategy = StrategyConfig(**payload)
        db.add(strategy)
    else:
        for key, value in payload.items():
            setattr(strategy, key, value)
    db.commit()
    db.refresh(strategy)
    return ok(strategy.to_dict(), "保存成功")


@router.get("/list", summary="获取选股方案列表")
def list_strategies(db: Session = Depends(get_db)):
    strategies = db.query(StrategyConfig).order_by(StrategyConfig.updated_at.desc()).all()
    return ok([s.to_dict() for s in strategies])
