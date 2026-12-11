from fastapi import APIRouter, HTTPException
from pydantic import BaseModel
from services.stock_service import get_stock_mt_std_list

router = APIRouter()


class StockMtStdRequest(BaseModel):
  stock_name: str = ""  # 선택 입력, 기본값 ""


@router.post("/stockmt-std")
def create_or_query_stock_mt_std(req: StockMtStdRequest):
  result = get_stock_mt_std_list(stock_name=req.stock_name)
  if result.get("status") == "error":
    raise HTTPException(status_code=500, detail=result.get("message"))
  return result