package org.example.socket;

import java.io.IOException;
import java.io.PrintWriter;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Scanner;

public class SocketServer {
    public static void main(String[] args) throws IOException {

        // 开启9999端口
        ServerSocket serverSocket = new ServerSocket(9999);


        System.out.println("Socket服务已启动，等待连接...");

        // 等待客户端连接
        Socket socket = serverSocket.accept();

        System.out.println("客户端已连接");

        // 输出流
        PrintWriter out =
                new PrintWriter(socket.getOutputStream(), true);

        // 控制台输入
        Scanner scanner = new Scanner(System.in);

        while (true) {

            // 输入一行
            String line = scanner.nextLine();

            // 发送给 flink
            out.println(line);
        }
    }
}
