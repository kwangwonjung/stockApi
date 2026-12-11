from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from api.endpoints import batch
from api.endpoints import stock
from api.endpoints import dvd


app = FastAPI()

# CORS 설정
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# 라우터 등록 (주소 앞에 자동으로 /api/v1/stocks가 붙습니다)
app.include_router(batch.router, prefix="/api/batchs", tags=["Batchs"])

app.include_router(stock.router, prefix="/api/stocks", tags=["stocks"])

app.include_router(dvd.router, prefix="/api/dvds", tags=["dvds"])

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="127.0.0.1", port=8000, reload=True)