from typing import Optional
from fastapi import FastAPI, Depends, HTTPException, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.security import OAuth2PasswordBearer, OAuth2PasswordRequestForm
from pydantic import BaseModel
from kafka import KafkaProducer
from sqlalchemy.orm import Session
from passlib.context import CryptContext
from jose import JWTError, jwt
import json
import redis
import time
import uuid
from datetime import datetime, timedelta

from .database import SessionMaster, SessionSlave, SessionModel, MessageModel, UserModel

# --- 安全配置 ---
SECRET_KEY = "cloud_course_secret_key" # 真实项目中要保密
ALGORITHM = "HS256"
ACCESS_TOKEN_EXPIRE_MINUTES = 30

pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")
oauth2_scheme = OAuth2PasswordBearer(tokenUrl="api/login")

app = FastAPI()

# 跨域配置
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# 基础设施连接
try:
    redis_client = redis.Redis(host='localhost', port=6379, decode_responses=True)
    producer = KafkaProducer(
        bootstrap_servers=['localhost:9092'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
except:
    pass

# 数据库依赖
def get_db_master():
    db = SessionMaster()
    try: yield db
    finally: db.close()

def get_db_slave():
    db = SessionSlave()
    try: yield db
    finally: db.close()

# --- 认证工具函数 ---
def verify_password(plain_password, hashed_password):
    return pwd_context.verify(plain_password, hashed_password)

def get_password_hash(password):
    return pwd_context.hash(password)

def create_access_token(data: dict):
    to_encode = data.copy()
    expire = datetime.utcnow() + timedelta(minutes=ACCESS_TOKEN_EXPIRE_MINUTES)
    to_encode.update({"exp": expire})
    encoded_jwt = jwt.encode(to_encode, SECRET_KEY, algorithm=ALGORITHM)
    return encoded_jwt

# --- 依赖注入：获取当前登录用户 ---
async def get_current_user(token: str = Depends(oauth2_scheme), db: Session = Depends(get_db_slave)):
    credentials_exception = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Could not validate credentials",
        headers={"WWW-Authenticate": "Bearer"},
    )
    try:
        payload = jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHM])
        username: str = payload.get("sub")
        if username is None:
            raise credentials_exception
    except JWTError:
        raise credentials_exception
    
    # 从数据库查用户是否存在
    user = db.query(UserModel).filter(UserModel.username == username).first()
    if user is None:
        raise credentials_exception
    return user

# --- Pydantic 模型 ---
class UserCreate(BaseModel):
    username: str
    password: str

class ChatRequest(BaseModel):
    session_id: Optional[str] = None
    message: str

class SaveAIRequest(BaseModel):
    session_id: str
    content: str

# --- 接口实现 ---

# 1. 注册 (写主库)
@app.post("/api/register")
def register(user: UserCreate, db: Session = Depends(get_db_master)):
    # 查重 (可以用从库查，但为了严谨这里先忽略)
    db_user = db.query(UserModel).filter(UserModel.username == user.username).first()
    if db_user:
        raise HTTPException(status_code=400, detail="Username already registered")
    
    hashed_password = get_password_hash(user.password)
    new_user = UserModel(username=user.username, hashed_password=hashed_password)
    db.add(new_user)
    db.commit()
    return {"msg": "User created successfully"}

# 2. 登录 (读从库，生成Token)
@app.post("/api/login")
def login(form_data: OAuth2PasswordRequestForm = Depends(), db: Session = Depends(get_db_slave)):
    user = db.query(UserModel).filter(UserModel.username == form_data.username).first()
    if not user or not verify_password(form_data.password, user.hashed_password):
        raise HTTPException(status_code=400, detail="Incorrect username or password")
    
    access_token = create_access_token(data={"sub": user.username})
    return {"access_token": access_token, "token_type": "bearer", "username": user.username}

# 3. 聊天接口 (需要登录)
@app.post("/api/chat")
def chat(
    request: ChatRequest, 
    current_user: UserModel = Depends(get_current_user), # <--- 必须登录才能调用
    db: Session = Depends(get_db_master)
):
    session_id = request.session_id
    
    # 新建会话
    if not session_id:
        session_id = str(uuid.uuid4())
        new_session = SessionModel(
            session_id=session_id, 
            user_id=current_user.username,  # 使用真实用户名
            title=request.message[:15]
        )
        db.add(new_session)
    
    # 存消息
    user_msg = MessageModel(session_id=session_id, role="user", content=request.message)
    db.add(user_msg)
    db.commit()
    
    # 发 Kafka
    task_id = f"task_{session_id}_{int(time.time())}"
    payload = {
        "task_id": task_id, 
        "session_id": session_id,
        "prompt": request.message
    }
    producer.send('llm_queue', payload)
    
    return {"status": "queued", "task_id": task_id, "session_id": session_id}

# 4. 获取历史会话 (需要登录)
@app.get("/api/sessions")
def get_sessions(
    current_user: UserModel = Depends(get_current_user),
    db: Session = Depends(get_db_slave)
):
    # 只查当前用户的会话
    sessions = db.query(SessionModel).filter(SessionModel.user_id == current_user.username).order_by(SessionModel.created_at.desc()).all()
    return sessions

@app.get("/api/messages/{session_id}")
def get_messages(session_id: str, db: Session = Depends(get_db_slave)):
    msgs = db.query(MessageModel).filter(MessageModel.session_id == session_id).order_by(MessageModel.created_at.asc()).all()
    return msgs

@app.get("/api/result/{task_id}")
def get_result(task_id: str):
    result = redis_client.get(f"result:{task_id}")
    if result: return {"status": "finished", "data": result}
    return {"status": "processing"}

@app.post("/api/save_ai_response")
def save_ai_msg(req: SaveAIRequest, db: Session = Depends(get_db_master)):
    ai_msg = MessageModel(session_id=req.session_id, role="ai", content=req.content)
    db.add(ai_msg)
    db.commit()
    return {"status": "saved"}