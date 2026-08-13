"""
gRPC 聊天客户端
================
连接到服务端, 使用双向流式 RPC 实现互相对话。

工作原理:
  1. 客户端调用 Chat 方法, 打开一个双向流
  2. 使用两个线程:
     - 发送线程: 读取键盘输入 -> 通过流的 write() 发送
     - 接收线程: 通过流的 read() 接收 -> 打印到屏幕
  3. 任一方输入 "quit" 即结束对话

gRPC 双向流式 RPC 的客户端 API:
  - response_iterator = stub.Chat(request_iterator)
  - request_iterator 是一个生成器/迭代器, yield 的每条消息都会发送给服务端
  - response_iterator 用于读取服务端返回的消息流
"""

import threading
import time
from datetime import datetime

import grpc
import chat_pb2
import chat_pb2_grpc

CLIENT_NAME = "Client"
HOST = "127.0.0.1"
PORT = 50051


def chat_with_server():
    """与服务端进行双向流式对话"""

    # 连接到服务端
    channel = grpc.insecure_channel(f"{HOST}:{PORT}")
    stub = chat_pb2_grpc.ChatServiceStub(channel)

    print("=" * 50)
    print(f"  gRPC 聊天客户端")
    print(f"  连接地址: {HOST}:{PORT}")
    print(f"  本机名称: {CLIENT_NAME}")
    print(f"  输入 'quit' 退出对话")
    print("=" * 50)

    # 对话结束标志
    finished = threading.Event()

    # --- 发送队列: 主线程放入键盘输入, 发送线程从中取出并发送 ---
    import queue
    send_queue = queue.Queue()

    # --- 消息生成器: 作为 request_iterator 传给 stub.Chat() ---
    # gRPC 会逐个读取生成器 yield 的消息, 通过流发送给服务端
    def message_generator():
        while not finished.is_set():
            try:
                msg_data = send_queue.get(timeout=1.0)
                if msg_data is None:
                    # 哨兵值, 结束流
                    return
                content = msg_data
                yield chat_pb2.ChatMessage(
                    sender=CLIENT_NAME,
                    content=content,
                    timestamp=datetime.now().strftime("%H:%M:%S"),
                )
            except queue.Empty:
                continue

    # --- 打开双向流 ---
    # 调用 Chat RPC, 传入消息生成器, 返回响应迭代器
    response_iterator = stub.Chat(message_generator())

    # --- 接收线程: 读取服务端返回的消息 ---
    def receive_messages():
        try:
            for msg in response_iterator:
                print(f"\r[{msg.timestamp}] {msg.sender}: {msg.content}")
                print(f"[{CLIENT_NAME}] > ", end="", flush=True)

                if msg.content.strip().lower() == "quit":
                    print("\n服务端已退出对话。")
                    finished.set()
                    send_queue.put(None)
                    return
        except grpc.RpcError as e:
            if e.code() == grpc.StatusCode.CANCELLED:
                pass
            else:
                print(f"\n[RPC错误] {e.code()}: {e.details()}")
            finished.set()
            send_queue.put(None)

    recv_thread = threading.Thread(target=receive_messages, daemon=True)
    recv_thread.start()

    # --- 主线程: 读取键盘输入 ---
    try:
        while not finished.is_set():
            try:
                content = input(f"[{CLIENT_NAME}] > ")
                if content.strip().lower() == "quit":
                    print("正在退出...")
                    # 先发送 quit 通知服务端, 再关闭本地流
                    send_queue.put("quit")
                    time.sleep(0.5)  # 等待消息发送完成
                    finished.set()
                    send_queue.put(None)
                    break
                if content.strip():
                    send_queue.put(content)
            except EOFError:
                finished.set()
                send_queue.put(None)
                break
    except KeyboardInterrupt:
        print("\n客户端被中断。")
        finished.set()
        send_queue.put(None)

    # 等待接收线程结束
    recv_thread.join(timeout=2)
    channel.close()
    print("客户端已断开连接。")


if __name__ == "__main__":
    chat_with_server()
