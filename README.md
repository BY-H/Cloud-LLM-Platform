要“从头开始启动”整个项目，我们需要按照**依赖顺序**依次启动各个组件。就像开一家餐厅，得先通水电（Docker），再让厨师就位（Ollama/Worker），最后服务员开门迎客（Backend/Frontend）。

以下是**标准启动流程手册**，请按顺序操作：

### ---

**🟢 准备工作 (如果是新电脑或刚改了依赖)**

确保你安装了所有最新添加的库（RAG 和 用户认证需要的库）：

Bash

pip install fastapi uvicorn sqlalchemy pymysql redis kafka-python requests chromadb sentence-transformers passlib\[bcrypt\] python-jose\[cryptography\] python-multipart

### ---

**1️⃣ 第一步：启动基础设施 (Docker)**

**目标**：启动 MySQL, Redis, Kafka, Zookeeper。

1. 打开一个终端，进入项目根目录。  
2. 运行命令：  
   Bash  
   docker-compose up \-d

3. **检查**：运行 docker ps，确保 5 个容器都在运行且状态是 Up。

### ---

**2️⃣ 第二步：启动大模型引擎 (Ollama)**

**目标**：确保底层模型服务可用。

1. **检查**：看电脑右下角任务栏有没有 Ollama 的小图标。  
2. **如果没有**：在终端输入 ollama serve 或者直接运行 Ollama 应用程序。  
3. **验证**：浏览器访问 http://localhost:11434，显示 "Ollama is running" 即成功。

### ---

**3️⃣ 第三步：初始化数据 (可选，仅第一次或需重置时做)**

**目标**：生成 RAG 向量数据库，或者重置知识库。

1. 在终端运行：  
   Bash  
   python init\_vector\_db.py

2. 看到“✅ 知识库初始化完成”即可。

### ---

**4️⃣ 第四步：启动后端 API (Backend)**

**目标**：启动 Web 服务器，处理前端请求和数据库读写。

1. **打开一个新的终端窗口**。  
2. 运行命令：  
   Bash  
   uvicorn backend.main:app \--reload

3. 成功标志：看到 Application startup complete。  
   (这一步会自动创建 MySQL 中的 users, sessions, messages 表)

### ---

**5️⃣ 第五步：启动 AI 厨师 (Worker)**

**目标**：监听 Kafka，处理推理任务。

1. **打开又一个新的终端窗口**。  
2. 运行命令：  
   Bash  
   python worker/worker.py

3. **成功标志**：看到 ✅ Worker 已启动！(RAG 模式)。

### ---

**6️⃣ 第六步：打开前端 (Frontend)**

**目标**：用户界面。

1. 找到项目里的 index.html 文件。  
2. 双击用浏览器（Chrome/Edge）打开。  
3. **操作流程**：  
   * 如果你清空过数据库，点击“去注册”，注册一个新账号（如 admin / 123456）。  
   * 登录。  
   * 开始新对话。

### ---

**🛑 如何“完全清空”并重来？ (删库跑路模式)**

如果你把数据搞乱了，或者想演示“从零开始部署”的全过程，请按这个步骤**彻底重置**：

1. **停止所有 Python 进程**：在 Worker 和 Backend 的终端按 Ctrl+C。  
2. **销毁 Docker 环境**（这会删除 MySQL 里的用户和聊天记录）：  
   Bash  
   docker-compose down \-v

   *(注意：加了 \-v 会删除数据卷，不加 \-v 数据还会保留)*  
3. **删除本地文件**（可选）：  
   * 删除 data/mysql 文件夹（如果存在）。  
   * 删除 data/chroma\_db 文件夹。  
4. **重新开始**：从上面的**第一步**开始执行。

### ---

**🖥️ 终端窗口管理建议**

为了方便调试，建议你在屏幕上同时保留 **3 个终端窗口**：

| 窗口 | 运行命令 | 作用 | 观察重点 |
| :---- | :---- | :---- | :---- |
| **窗口 1** | uvicorn backend.main:app ... | 接受请求 | 报错信息 (422/500) |
| **窗口 2** | python worker/worker.py | 处理任务 | 📨 收到任务 / 📖 检索到知识 |
| **窗口 3** | (空闲) | 用于 docker-compose 或 init\_vector\_db.py | 基础设施管理 |

现在，你可以自信地按下启动键了！🚀