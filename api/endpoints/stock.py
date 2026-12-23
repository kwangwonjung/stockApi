from fastapi import APIRouter, HTTPException
from pydantic import BaseModel
from services.stock_service import get_stock_mt_std_list, get_stock_periods, get_stock_sum

router = APIRouter()

###################
# 종목 마스터 조회
####################
class StockMtStdRequest(BaseModel):
  stock_name: str = ""  # 선택 입력, 기본값 ""

@router.post("/stockmt-std")
def create_or_query_stock_mt_std(req: StockMtStdRequest):
  result = get_stock_mt_std_list(stock_name=req.stock_name)
  if result.get("status") == "error":
    raise HTTPException(status_code=500, detail=result.get("message"))
  return result
###################
# 종목 정보 combo 조회
####################
class StockPeriodsRequest(BaseModel):
  user_code: str = "musicholic"

@router.post("/stock-periods")
def query_stock_periods(req: StockPeriodsRequest):
  result = get_stock_periods(user_code=req.user_code)
  if result.get("status") == "error":
    raise HTTPException(status_code=500, detail=result.get("message"))
  return result
###################
# 종목 SUM 정보 조회
####################

class StockSumRequest(BaseModel):
    from_yyyymm: str
    to_yyyymm: str
    stock_code: str = ""
    kospi_100: str = ""
    kospi_200: str = ""
    krx_100: str = ""
    korea_value: str = ""
    kospi_highdiv50: str = ""
    kospi_growth50: str = ""
    krx_reits: str = ""
    stock_yn: str = ""
    target_price: str = ""

@router.post("/stock-sum")
def query_stock_sum(req: StockSumRequest):
    result = get_stock_sum(
        from_yyyymm=req.from_yyyymm,
        to_yyyymm=req.to_yyyymm,
        stock_code=req.stock_code,
        kospi_100=req.kospi_100,
        kospi_200=req.kospi_200,
        krx_100=req.krx_100,
        korea_value=req.korea_value,
        kospi_highdiv50=req.kospi_highdiv50,
        kospi_growth50=req.kospi_growth50,
        krx_reits=req.krx_reits,
        stock_yn=req.stock_yn,
        target_price=req.target_price,
    )
    if result.get("status") == "error":
        raise HTTPException(status_code=500, detail=result.get("message"))
    return result