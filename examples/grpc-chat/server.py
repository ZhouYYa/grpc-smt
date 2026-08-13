"""
gRPC 聊天服务端
================
使用双向流式 RPC (Bidirectional Streaming) 实现两个进程互相对话。

工作原理:
  1. 服务端实现 Chat 方法，接收客户端的消息流 (request_iterator)
  2. 同时通过 yield 向客户端返回消息流
  3. 使用两个线程分别处理: 读取客户端消息 / 从键盘输入发送消息
  4. 任一方输入 "quit" 即结束对话

gRPC 四种 RPC 模式:
  - Unary:        一次请求 -> 一次响应    (普通函数调用)
  - Server Stream: 一次请求 -> 流式响应    (服务端推送)
  - Client Stream: 流式请求 -> 一次响应    (客户端上传)
  - Bidirectional: 流式请求 -> 流式响应    (本示例: 实时对话)
"""

import threading
import queue
import time
from datetime import datetime
from concurrent import futures

import grpc
import chat_pb2
import chat_pb2_grpc

SERVER_NAME = "Server"
HOST = "127.0.0.1"
PORT = 50051


class ChatServicer(chat_pb2_grpc.ChatServiceServicer):
    """
    实现 ChatService 的服务逻辑。
    每个客户端连接都会创建一个独立的 ChatServicer 实例。
    """

    def __init__(self):
        # 发送队列: 主线程把键盘输入的消息放入队列, Chat 方法从中取出并发送
        self.send_queue = queue.Queue()
        # 对话结束标志
        self.finished = False

    def Chat(self, request_iterator, context):
        """
        双向流式 RPC 的核心方法。

        参数:
          request_iterator: 客户端发来的消息流 (迭代器)
          context:          gRPC 上下文 (可获取连接信息、设置错误等)

        返回:
          一个消息流 (生成器), 每次 yield 一条消息发给客户端

        关键点: 这个方法既是"接收方"又是"发送方"
          - 一个线程遍历 request_iterator 读取客户端消息
          - 主循环从 send_queue 取消息并 yield 给客户端
        """

        # --- 线程1: 接收客户端消息 ---
        def receive_messages():
            try:
                for msg in request_iterator:
                    print(f"\r[{msg.timestamp}] {msg.sender}: {msg.content}")
                    # 重置输入提示符
                    print(f"[{SERVER_NAME}] > ", end="", flush=True)

                    if msg.content.strip().lower() == "quit":
                        print("\n对方已退出对话。")
                        self.finished = True
                        # 放入哨兵值唤醒主循环
                        self.send_queue.put(None)
                        return
            except Exception as e:
                print(f"\n[接收错误] {e}")
                self.finished = True
                self.send_queue.put(None)

        recv_thread = threading.Thread(target=receive_messages, daemon=True)
        recv_thread.start()

        # --- 主循环: 发送消息给客户端 ---
        # yield 一条消息 = 通过 gRPC 流发送给客户端
        while not self.finished:
            try:
                # 阻塞等待队列中的消息 (超时1秒, 以便周期性检查 finished 标志)
                msg_data = self.send_queue.get(timeout=1.0)
                if msg_data is None:
                    # 哨兵值, 对话结束
                    break
                sender, content = msg_data
                yield chat_pb2.ChatMessage(
                    sender=sender,
                    content=content,
                    timestamp=datetime.now().strftime("%H:%M:%S"),
                )
            except queue.Empty:
                continue

    def put_message(self, content):
        """供主线程调用: 将键盘输入的消息放入发送队列"""
        if not self.finished:
            self.send_queue.put((SERVER_NAME, content))


def serve():
    """启动 gRPC 服务器"""

    # 创建服务实例 (用于接收键盘输入)
    servicer = ChatServicer()

    # 将服务方法绑定到 servicer 实例
    # 注意: gRPC 默认为每个 RPC 调用创建新的 servicer 实例,
    #        这里需要确保所有调用使用同一个 servicer 以共享 send_queue
    class SharedServicer(chat_pb2_grpc.ChatServiceServicer):
        def Chat(self, request_iterator, context):
            return servicer.Chat(request_iterator, context)

    # 创建 gRPC 服务器, 使用线程池处理并发请求
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    chat_pb2_grpc.add_ChatServiceServicer_to_server(SharedServicer(), server)

    # 绑定地址和端口, 启动服务
    server.add_insecure_port(f"{HOST}:{PORT}")
    server.start()

    print("=" * 50)
    print(f"  gRPC 聊天服务端已启动")
    print(f"  监听地址: {HOST}:{PORT}")
    print(f"  本机名称: {SERVER_NAME}")
    print(f"  输入 'quit' 退出对话")
    print("=" * 50)
    print("等待客户端连接...\n")

    # --- 主线程: 读取键盘输入, 放入发送队列 ---
    try:
        while not servicer.finished:
            try:
                # 使用 input 阻塞读取键盘输入
                content = input(f"[{SERVER_NAME}] > ")
                if content.strip().lower() == "quit":
                    print("正在退出...")
                    servicer.finished = True
                    # 通知客户端
                    servicer.put_message("quit")
                    break
                if content.strip():
                    servicer.put_message(content)
            except EOFError:
                break
    except KeyboardInterrupt:
        print("\n服务端被中断。")

    # 优雅关闭: 等待正在处理的 RPC 完成
    server.stop(grace=2)
    print("服务端已关闭。")


if __name__ == "__main__":
    serve()
