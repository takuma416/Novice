#include <cstdint>
#include <cstdio>

#define _WINSOCK_DEPRECATED_NO_WARNINGS
#include <winsock2.h>

#include <Novice.h>

#ifdef USE_IMGUI
#include <imgui.h>

#pragma comment(lib, "WSock32.lib")
#endif

const char kWindowTitle[] = "Server (Auto Reply)";

int32_t WINAPI WinMain(HINSTANCE, HINSTANCE, LPSTR, int32_t) {
	Novice::Initialize(kWindowTitle, 1280, 720);

	// ImGui 初期化
#ifdef USE_IMGUI
	ImGuiIO& io = ImGui::GetIO();
	io.Fonts->Clear();
	ImFont* loadedFont = io.Fonts->AddFontFromFileTTF("C:/Windows/Fonts/meiryo.ttc", 18.0f, NULL, io.Fonts->GetGlyphRangesJapanese());
	if (!loadedFont) {
		io.Fonts->AddFontDefault();
	}
	io.Fonts->Build();
#endif

	WSADATA wsaData{};
	if (WSAStartup(MAKEWORD(2, 0), &wsaData) != 0) {
		return 1;
	}

	SOCKET listenSocket = socket(AF_INET, SOCK_STREAM, 0);
	sockaddr_in serverAddr{};
	serverAddr.sin_family = AF_INET;
	serverAddr.sin_port = htons(8000);
	serverAddr.sin_addr.S_un.S_addr = INADDR_ANY;

	bind(listenSocket, (sockaddr*)&serverAddr, sizeof(serverAddr));
	listen(listenSocket, 5);

	u_long val = 1;
	ioctlsocket(listenSocket, FIONBIO, &val); // ノンブロッキング

	SOCKET clientSocket = INVALID_SOCKET;
	char logBuffer[256] = "Waiting for connection...";

	while (Novice::ProcessMessage() == 0) {
		Novice::BeginFrame();

		// --- 通信処理 ---
		if (clientSocket == INVALID_SOCKET) {
			sockaddr_in clientAddr{};
			int len = sizeof(clientAddr);
			SOCKET newSocket = accept(listenSocket, (sockaddr*)&clientAddr, &len);
			if (newSocket != INVALID_SOCKET) {
				clientSocket = newSocket;
				ioctlsocket(clientSocket, FIONBIO, &val);
				sprintf_s(logBuffer, "Client Connected.");
			}
		} else {
			// データ受信
			char recvBuf[1024] = {0};
			int recvLen = recv(clientSocket, recvBuf, sizeof(recvBuf) - 1, 0);

			if (recvLen > 0) {
				// 受け取ったメッセージを表示
				sprintf_s(logBuffer, "Received: %s", recvBuf);

				// 返信用メッセージを作成 ("Server received: [元の文]" という形にする)
				char replyBuf[1024];
				sprintf_s(replyBuf, "Server received: %s", recvBuf);

				// 返信を送信
				send(clientSocket, replyBuf, int(strlen(replyBuf)), 0);
			} else if (recvLen == 0) {
				closesocket(clientSocket);
				clientSocket = INVALID_SOCKET;
				sprintf_s(logBuffer, "Client Disconnected.");
			} else {
				if (WSAGetLastError() != WSAEWOULDBLOCK) {
					closesocket(clientSocket);
					clientSocket = INVALID_SOCKET;
				}
			}
		}

		// --- 画面表示 ---
		ImGui::Begin("Server Monitor");
		ImGui::Text("Status: %s", clientSocket == INVALID_SOCKET ? "Listening..." : "Connected");
		ImGui::Separator();
		ImGui::Text("Last Log: %s", logBuffer);
		ImGui::End();

		Novice::EndFrame();
		if (Novice::CheckHitKey(DIK_ESCAPE)) {
			break;
		}
	}

	if (clientSocket != INVALID_SOCKET) {
		closesocket(clientSocket);
	}
	closesocket(listenSocket);
	WSACleanup();
	Novice::Finalize();
	return 0;
}