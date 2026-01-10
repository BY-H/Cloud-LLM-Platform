from sqlalchemy import create_engine, Column, String, Text, DateTime, Integer
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker
import datetime

# 数据库地址
DB_MASTER_URL = "mysql+pymysql://root:rootpassword@localhost:3306/cloud_llm_db"
DB_SLAVE_URL  = "mysql+pymysql://root:rootpassword@localhost:3306/cloud_llm_db"

engine_master = create_engine(DB_MASTER_URL)
SessionMaster = sessionmaker(autocommit=False, autoflush=False, bind=engine_master)

engine_slave = create_engine(DB_SLAVE_URL)
SessionSlave = sessionmaker(autocommit=False, autoflush=False, bind=engine_slave)

Base = declarative_base()

# --- 新增：用户模型 ---
class UserModel(Base):
    __tablename__ = "users"
    id = Column(Integer, primary_key=True, index=True)
    username = Column(String(50), unique=True, index=True)
    hashed_password = Column(String(255))
    created_at = Column(DateTime, default=datetime.datetime.now)

class SessionModel(Base):
    __tablename__ = "sessions"
    session_id = Column(String(50), primary_key=True)
    title = Column(String(100))
    user_id = Column(String(50)) # 这里将存储用户名
    created_at = Column(DateTime, default=datetime.datetime.now)

class MessageModel(Base):
    __tablename__ = "messages"
    id = Column(Integer, primary_key=True, index=True)
    session_id = Column(String(50))
    role = Column(String(10))
    content = Column(Text)
    created_at = Column(DateTime, default=datetime.datetime.now)

# 自动建表
Base.metadata.create_all(bind=engine_master)