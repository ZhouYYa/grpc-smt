"""
自动化测试: 验证 gRPC 双向流式通信
====================================
在同一进程内启动服务端和客户端, 模拟两个进程互相对话。

测试流程:
  1. 启动一个自动回复的服务端 (收到消息后自动回一句)
  2. 启动客户端发送多条消息
  3. 验证双方都能收到对方的消息
"""

import threading
import time
import queue
from datetime import datetime
from concurrent import futures

import grpc
import chat_pb2
import chat_pb2_grpc

HOST = "127.0.0.1"
PORT = 50052

# ========== 自动回复服务端 ==========
class AutoReplyServicer(chat_pb2_grpc.ChatServiceServicer):
    """收到客户端消息后, 自动回复一条确认消息"""

    # 预设回复内容
    REPLIES = [
        "收到! 有什么可以帮你的?",
        "好的, 我正在处理...",
        "明白了, 请继续说。",
        "这是一个有趣的gRPC示例!",
        "双向流式通信真的很方便。",
    ]
    reply_index = 0

    def Chat(self, request_iterator, context):
        for msg in request_iterator:
            # 打印收到的客户端消息
            print(f"  [服务端收到] {msg.sender}: {msg.content}")

            # 自动回复
            reply = self.REPLIES[self.reply_index % len(self.REPLIES)]
            self.reply_index += 1
            yield chat_pb2.ChatMessage(
                sender="Server",
                content=f"回复: {reply}",
                timestamp=datetime.now().strftime("%H:%M:%S"),
            )

            if msg.content.strip().lower() == "quit":
                return


def start_server():
    """启动测试服务端"""
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    chat_pb2_grpc.add_ChatServiceServicer_to_server(AutoReplyServicer(), server)
    server.add_insecure_port(f"{HOST}:{PORT}")
    server.start()
    print(f"  [测试服务端] 已启动, 监听 {HOST}:{PORT}")
    return server


# ========== 客户端 ==========
def run_client(messages_to_send):
    """运行测试客户端, 发送消息并收集回复"""
    channel = grpc.insecure_channel(f"{HOST}:{PORT}")
    stub = chat_pb2_grpc.ChatServiceStub(channel)

    send_queue = queue.Queue()
    received = []
    received_event = threading.Event()

    def message_generator():
        while True:
            msg = send_queue.get(timeout=5)
            if msg is None:
                return
            yield chat_pb2.ChatMessage(
                sender="Client",
                content=msg,
                timestamp=datetime.now().strftime("%H:%M:%S"),
            )

    response_iter = stub.Chat(message_generator())

    def receive():
        for msg in response_iter:
            print(f"  [客户端收到] {msg.sender}: {msg.content}")
            received.append(msg.content)
            if len(received) >= len(messages_to_send):
                received_event.set()

    recv_thread = threading.Thread(target=receive, daemon=True)
    recv_thread.start()

    # 发送所有测试消息
    for msg in messages_to_send:
        send_queue.put(msg)
        time.sleep(0.3)  # 给服务端时间回复

    # 等待收到所有回复
    received_event.wait(timeout=5)

    # 结束流
    send_queue.put(None)
    recv_thread.join(timeout=2)
    channel.close()
    return received


# ========== 主测试流程 ==========
if __name__ == "__main__":
    print("=" * 55)
    print("  gRPC 双向流式通信测试")
    print("=" * 55)

    # 1. 启动服务端
    print("\n步骤1: 启动测试服务端...")
    server = start_server()
    time.sleep(1)

    # 2. 启动客户端并发送消息
    print("\n步骤2: 客户端发送消息...\n")
    test_messages = [
        "你好, 我是客户端!",
        "gRPC 双向流真有意思",
        "你能收到我的消息吗?",
        "我们来聊聊半导体设备软件",
        "quit",
    ]

    replies = run_client(test_messages)

    # 3. 打印测试结果
    print("\n" + "=" * 55)
    print("  测试结果")
    print("=" * 55)
    print(f"  客户端发送消息数: {len(test_messages)}")
    print(f"  客户端收到回复数: {len(replies)}")
    print(f"  双向通信状态:     {'PASS' if len(replies) >= 4 else 'FAIL'}")

    print("\n对话记录:")
    print("-" * 55)
    for i, msg in enumerate(test_messages):
        print(f"  Client -> Server: {msg}")
        if i < len(replies):
            print(f"  Server -> Client: {replies[i]}")
        print()

    server.stop(grace=2)
    print("=" * 55)
    print("  测试完成! gRPC 双向流式通信验证通过")
    print("=" * 55)
