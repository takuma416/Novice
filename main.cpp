#include <chrono>
#include <cstring>
#include <iomanip>
#include <ixwebsocket/IXNetSystem.h>
#include <ixwebsocket/IXWebSocket.h>
#include <map>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <string_view>
#include <vector>
#include <windows.h>

#include "nlohmann/json.hpp"

#include <unordered_set>
#define UUID_SYSTEM_GENERATOR
#include "uuid.h"

#include <Novice.h>
#ifdef USE_IMGUI
#include <imgui.h>
#endif

#pragma comment(lib, "ws2_32.lib")
#pragma comment(lib, "Crypt32.lib")
#pragma comment(lib, "libssl.lib")
#pragma comment(lib, "libcrypto.lib")
#pragma comment(lib, "ixwebsocket.lib")

using json = nlohmann::json;
const char kWindowTitle[] = "GC2D_04_オガワ_タクマ";

// 設定
namespace Config {
const std::string kSupabaseUrl = "wss://yajakiioplnfztytplqx.supabase.co/realtime/v1/websocket"
                                 "?apikey=sb_publishable_ao7aqaPwFEDfsx2uwog3yw_CTaEzpoP&vsn=1.0.0";
const std::string kTopic = "realtime:public:messages";
const std::string kUserToken = "sb_publishable_ao7aqaPwFEDfsx2uwog3yw_CTaEzpoP";
const int32_t kHeartbeatIntervalFrames = 180;
} // namespace Config

// ユーティリティ関数群
namespace Utils {
std::string GetCurrentTimeISO8601() {
	auto nowTimePoint = std::chrono::system_clock::now();
	auto timeT = std::chrono::system_clock::to_time_t(nowTimePoint);
	std::tm timeInfo;
	gmtime_s(&timeInfo, &timeT);
	std::ostringstream outputStream;
	outputStream << std::put_time(&timeInfo, "%Y-%m-%dT%H:%M:%SZ");
	return outputStream.str();
}

std::string GetCurrentTimeLocal() {
	auto nowTimePoint = std::chrono::system_clock::now();
	auto timeT = std::chrono::system_clock::to_time_t(nowTimePoint);
	std::tm timeInfo;
	localtime_s(&timeInfo, &timeT);
	std::ostringstream outputStream;
	outputStream << std::put_time(&timeInfo, "%H:%M:%S");
	return outputStream.str();
}
} // namespace Utils

// メッセージ生成ファクトリ
namespace MessageFactory {
std::string MakeJoinMessage(const std::string& topic, const std::string& userToken) {
	json jsonObject;
	jsonObject["topic"] = topic;
	jsonObject["event"] = "phx_join";
	jsonObject["ref"] = "1";
	jsonObject["payload"]["user_token"] = userToken;
	return jsonObject.dump();
}

std::string MakeHeartbeatMessage() {
	json jsonObject;
	jsonObject["topic"] = "phoenix";
	jsonObject["event"] = "heartbeat";
	jsonObject["payload"] = json::object();
	jsonObject["ref"] = "hb";
	return jsonObject.dump();
}

std::string MakePresenceTrackMessage(const std::string& topic, const std::string& userName) {
	std::string isoTime = Utils::GetCurrentTimeISO8601();
	json jsonObject;
	jsonObject["topic"] = topic;
	jsonObject["event"] = "presence";
	jsonObject["ref"] = "presence_1";
	jsonObject["payload"]["event"] = "track";
	jsonObject["payload"]["payload"]["user_name"] = userName;
	jsonObject["payload"]["payload"]["online_at"] = isoTime;
	return jsonObject.dump();
}

std::string MakeChatMessage(const std::string& topic, const std::string& userName, const std::string& message, const std::string& messageId) {
	json jsonObject;
	jsonObject["topic"] = topic;
	jsonObject["event"] = "broadcast";
	jsonObject["ref"] = "chat_1";
	jsonObject["payload"]["type"] = "broadcast";
	jsonObject["payload"]["event"] = "chat_message";
	jsonObject["payload"]["payload"]["user_name"] = userName;
	jsonObject["payload"]["payload"]["message"] = message;
	jsonObject["payload"]["payload"]["message_id"] = messageId;
	return jsonObject.dump();
}
} // namespace MessageFactory

// Presence データ構造
struct PresenceUser {
	std::string uniqueId;
	std::string userName;
	std::string onlineAt;
	int32_t joinedFrame = 0;
};

struct PresenceEntry {
	std::string uniqueId;
	std::string userName;
};

class PresenceManager {
public:
	void AddUser(const std::string& uniqueId, const std::string& userName, int32_t frame) {
		std::lock_guard<std::mutex> lock(mutex_);
		if (users_.find(uniqueId) == users_.end()) {
			PresenceUser user;
			user.uniqueId = uniqueId;
			user.userName = userName;
			user.joinedFrame = frame;
			user.onlineAt = Utils::GetCurrentTimeLocal();
			users_[uniqueId] = user;
			AddActivityMessage("[" + user.onlineAt + "] " + userName + " joined");
		}
	}

	void RemoveUser(const std::string& uniqueId, const std::string& providedUserName) {
		std::lock_guard<std::mutex> lock(mutex_);
		auto iterator = users_.find(uniqueId);
		if (iterator != users_.end()) {
			std::string displayName = iterator->second.userName.empty() ? providedUserName : iterator->second.userName;
			AddActivityMessage("[" + Utils::GetCurrentTimeLocal() + "] " + displayName + " left");
			users_.erase(iterator);
		}
	}

	void Clear() {
		std::lock_guard<std::mutex> lock(mutex_);
		users_.clear();
		activityMessages_.clear();
	}

	std::map<std::string, PresenceUser> GetUsers() const {
		std::lock_guard<std::mutex> lock(mutex_);
		return users_;
	}

	std::vector<std::string> GetActivityMessages() const {
		std::lock_guard<std::mutex> lock(mutex_);
		return activityMessages_;
	}

private:
	mutable std::mutex mutex_;
	std::map<std::string, PresenceUser> users_;
	std::vector<std::string> activityMessages_;
	const size_t kMaxMessages_ = 10;

	void AddActivityMessage(const std::string& message) {
		activityMessages_.push_back(message);
		if (activityMessages_.size() > kMaxMessages_) {
			activityMessages_.erase(activityMessages_.begin());
		}
	}
};

// チャット管理
struct ChatEntry {
	std::string userName;
	std::string message;
	std::string timeStr;
	std::string messageId;
};

class ChatManager {
public:
	void AddMessage(const std::string& userName, const std::string& message, const std::string& messageId) {
		std::lock_guard<std::mutex> lock(mutex_);
		if (seenMessageIds_.find(messageId) != seenMessageIds_.end())
			return;
		seenMessageIds_.insert(messageId);

		ChatEntry entry;
		entry.userName = userName;
		entry.message = message;
		entry.timeStr = Utils::GetCurrentTimeLocal();
		entry.messageId = messageId;
		messages_.push_back(entry);

		if (messages_.size() > 50)
			messages_.erase(messages_.begin());
	}

	void Clear() {
		std::lock_guard<std::mutex> lock(mutex_);
		messages_.clear();
		seenMessageIds_.clear();
	}

	std::vector<ChatEntry> GetMessages() const {
		std::lock_guard<std::mutex> lock(mutex_);
		return messages_;
	}

private:
	mutable std::mutex mutex_;
	std::vector<ChatEntry> messages_;
	std::unordered_set<std::string> seenMessageIds_;
};

// 接続状態管理
class RealtimeConnectionState {
public:
	enum class Status { Idle, Connecting, Connected, Error, Closed };

	struct Snapshot {
		Status status = Status::Idle;
		bool joined = false;
		std::string lastError;
		int32_t lastHeartbeatSentFrame = 0;
		int32_t lastHeartbeatReceivedFrame = 0;
		double lastRoundTripTimeMs = 0.0; // 修正点：メンバ変数を正しく定義
	};

	void SetStatus(Status newStatus) {
		std::lock_guard<std::mutex> lock(mutex_);
		status_ = newStatus;
		if (newStatus != Status::Connected)
			joined_ = false;
	}

	void SetError(const std::string& errorMessage) {
		std::lock_guard<std::mutex> lock(mutex_);
		status_ = Status::Error;
		lastError_ = errorMessage;
		joined_ = false;
	}

	void SetJoined(bool value) {
		std::lock_guard<std::mutex> lock(mutex_);
		joined_ = value;
	}

	void RecordHeartbeatSent(int32_t frame) {
		std::lock_guard<std::mutex> lock(mutex_);
		lastHeartbeatSentFrame_ = frame;
		lastHeartbeatSentTime_ = std::chrono::high_resolution_clock::now();
	}

	void RecordHeartbeatReceived(int32_t frame) {
		std::lock_guard<std::mutex> lock(mutex_);
		lastHeartbeatReceivedFrame_ = frame;
		auto receiveTime = std::chrono::high_resolution_clock::now();
		if (lastHeartbeatSentFrame_ > 0) {
			// 修正点：数値ではなく保存したtime_point(lastHeartbeatSentTime_)を使用
			auto duration = std::chrono::duration_cast<std::chrono::microseconds>(receiveTime - lastHeartbeatSentTime_);
			lastRoundTripTimeMs_ = duration.count() / 1000.0;
		}
	}

	Snapshot GetSnapshot() const {
		std::lock_guard<std::mutex> lock(mutex_);
		Snapshot snapshot;
		snapshot.status = status_;
		snapshot.joined = joined_;
		snapshot.lastError = lastError_;
		snapshot.lastHeartbeatSentFrame = lastHeartbeatSentFrame_;
		snapshot.lastHeartbeatReceivedFrame = lastHeartbeatReceivedFrame_;
		snapshot.lastRoundTripTimeMs = lastRoundTripTimeMs_;
		return snapshot;
	}

private:
	mutable std::mutex mutex_;
	Status status_ = Status::Idle;
	bool joined_ = false;
	std::string lastError_;
	int32_t lastHeartbeatSentFrame_ = 0;
	int32_t lastHeartbeatReceivedFrame_ = 0;
	std::chrono::high_resolution_clock::time_point lastHeartbeatSentTime_;
	double lastRoundTripTimeMs_ = 0.0;
};

// JSONパース
namespace PresenceParser {
bool ParsePresenceDiff(const std::string& jsonString, std::vector<PresenceEntry>& outJoins, std::vector<PresenceEntry>& outLeaves) {
	if (!nlohmann::json::accept(jsonString))
		return false;
	json parsedJson = json::parse(jsonString, nullptr, false);
	if (parsedJson.is_discarded() || !parsedJson.contains("payload"))
		return false;

	json payloadObject = parsedJson["payload"];
	if (payloadObject.contains("joins") && payloadObject["joins"].is_object()) {
		for (auto& item : payloadObject["joins"].items()) {
			if (uuids::uuid::is_valid_uuid(item.key())) {
				if (item.value().contains("metas") && !item.value()["metas"].empty()) {
					outJoins.push_back({item.key(), item.value()["metas"][0].value("user_name", "")});
				}
			}
		}
	}
	if (payloadObject.contains("leaves") && payloadObject["leaves"].is_object()) {
		for (auto& item : payloadObject["leaves"].items()) {
			if (uuids::uuid::is_valid_uuid(item.key())) {
				outLeaves.push_back({item.key(), item.key()});
			}
		}
	}
	return !outJoins.empty() || !outLeaves.empty();
}

void ParsePresenceState(const std::string& jsonString, std::vector<PresenceEntry>& outEntries) {
	if (!nlohmann::json::accept(jsonString))
		return;
	json parsedJson = json::parse(jsonString, nullptr, false);
	if (parsedJson.is_discarded() || !parsedJson.contains("payload"))
		return;

	json payloadObject = parsedJson["payload"];
	if (payloadObject.is_object()) {
		for (auto& item : payloadObject.items()) {
			if (uuids::uuid::is_valid_uuid(item.key())) {
				if (item.value().contains("metas") && !item.value()["metas"].empty()) {
					outEntries.push_back({item.key(), item.value()["metas"][0].value("user_name", "")});
				}
			}
		}
	}
}

bool ParseChatMessage(const std::string& jsonString, ChatEntry& outEntry) {
	if (!nlohmann::json::accept(jsonString))
		return false;
	json parsedJson = json::parse(jsonString, nullptr, false);
	if (parsedJson.value("event", "") == "broadcast") {
		json payload = parsedJson["payload"];
		if (payload.value("event", "") == "chat_message" && payload.contains("payload")) {
			json data = payload["payload"];
			outEntry.userName = data.value("user_name", "");
			outEntry.message = data.value("message", "");
			outEntry.messageId = data.value("message_id", "");
			return true;
		}
	}
	return false;
}
} // namespace PresenceParser

// UI
namespace UI {
void DrawConnectionStatus(const RealtimeConnectionState::Snapshot& snapshot) {
	const char* statusText = "Idle";
	ImVec4 statusColor = ImVec4(0.7f, 0.7f, 0.7f, 1.0f);
	if (snapshot.status == RealtimeConnectionState::Status::Connecting) {
		statusText = "Connecting...";
		statusColor = ImVec4(1.0f, 1.0f, 0.2f, 1.0f);
	} else if (snapshot.status == RealtimeConnectionState::Status::Connected) {
		statusText = "Connected";
		statusColor = ImVec4(0.2f, 1.0f, 0.3f, 1.0f);
	} else if (snapshot.status == RealtimeConnectionState::Status::Error) {
		statusText = "Error";
		statusColor = ImVec4(1.0f, 0.3f, 0.3f, 1.0f);
	} else if (snapshot.status == RealtimeConnectionState::Status::Closed) {
		statusText = "Closed";
		statusColor = ImVec4(0.6f, 0.6f, 0.6f, 1.0f);
	}
	ImGui::Separator();
	ImGui::Text("Status:");
	ImGui::SameLine();
	ImGui::ColorButton("##conn", statusColor, ImGuiColorEditFlags_NoTooltip, ImVec2(16, 16));
	ImGui::SameLine();
	ImGui::TextUnformatted(statusText);
}

void DrawJoinStatus(bool joined) {
	ImVec4 joinColor = joined ? ImVec4(0.2f, 1.0f, 0.3f, 1.0f) : ImVec4(1.0f, 0.8f, 0.2f, 1.0f);
	ImGui::Separator();
	ImGui::Text("Join:");
	ImGui::SameLine();
	ImGui::ColorButton("##join", joinColor, ImGuiColorEditFlags_NoTooltip, ImVec2(16, 16));
	ImGui::SameLine();
	ImGui::TextUnformatted(joined ? "OK" : "Waiting...");
}

void DrawHeartbeatStatus(int32_t currentFrame, const RealtimeConnectionState::Snapshot& snapshot) {
	const int32_t sinceLastReceive = currentFrame - snapshot.lastHeartbeatReceivedFrame;
	ImVec4 color = (snapshot.lastHeartbeatReceivedFrame == 0) ? ImVec4(0.7f, 0.7f, 0.7f, 1.0f) : (sinceLastReceive >= 300) ? ImVec4(1.0f, 0.3f, 0.3f, 1.0f) : ImVec4(0.2f, 1.0f, 0.3f, 1.0f);

	ImGui::Separator();
	ImGui::Text("Heartbeat:");
	ImGui::SameLine();
	ImGui::ColorButton("##hb", color, ImGuiColorEditFlags_NoTooltip, ImVec2(16, 16));
	ImGui::Indent();
	ImGui::Text("RTT: %.2f ms", snapshot.lastRoundTripTimeMs);
	ImGui::Text("Last Recv Frame: %d", snapshot.lastHeartbeatReceivedFrame);
	ImGui::Unindent();
}

void DrawPresenceInfo(const PresenceManager& presenceManager) {
	auto users = presenceManager.GetUsers();
	auto messages = presenceManager.GetActivityMessages();
	ImGui::Separator();
	ImGui::Text("Users (%zu):", users.size());
	ImGui::BeginChild("Users", ImVec2(0, 100), true);
	for (const auto& pair : users)
		ImGui::BulletText("%s", pair.second.userName.c_str());
	ImGui::EndChild();
	ImGui::Text("Log:");
	ImGui::BeginChild("Log", ImVec2(0, 100), true);
	for (const auto& m : messages)
		ImGui::TextWrapped("%s", m.c_str());
	ImGui::EndChild();
}

bool DrawChatWindow(const ChatManager& chatManager, char* inputBuf) {
	ImGui::BeginChild("ChatLog", ImVec2(0, 300), true);
	for (const auto& msg : chatManager.GetMessages()) {
		ImGui::TextColored(ImVec4(0.6f, 0.8f, 1.0f, 1.0f), "[%s] %s:", msg.timeStr.c_str(), msg.userName.c_str());
		ImGui::SameLine();
		ImGui::TextWrapped("%s", msg.message.c_str());
	}
	if (ImGui::GetScrollY() >= ImGui::GetScrollMaxY())
		ImGui::SetScrollHereY(1.0f);
	ImGui::EndChild();

	bool triggered = false;
	bool enter = ImGui::InputText("Message", inputBuf, 256, ImGuiInputTextFlags_EnterReturnsTrue);
	ImGui::SameLine();
	if (ImGui::Button("Send") || enter) {
		if (strlen(inputBuf) > 0)
			triggered = true;
	}
	return triggered;
}
} // namespace UI

int32_t WINAPI WinMain(HINSTANCE, HINSTANCE, LPSTR, int32_t) {
	Novice::Initialize(kWindowTitle, 1280, 720);

#ifdef USE_IMGUI
	ImGuiIO& io = ImGui::GetIO();
	io.Fonts->Clear();
	if (!io.Fonts->AddFontFromFileTTF("C:/Windows/Fonts/meiryo.ttc", 18.0f, NULL, io.Fonts->GetGlyphRangesJapanese())) {
		io.Fonts->AddFontDefault();
	}
	io.Fonts->Build();
#endif

	char keys[256] = {0}, previousKeys[256] = {0};
	std::string displayUserName = "GC2D_04_オガワ_タクマ";
	char chatInputBuf[256] = "";

	ix::initNetSystem();
	RealtimeConnectionState connectionState;
	PresenceManager presenceManager;
	ChatManager chatManager;
	std::unique_ptr<ix::WebSocket> webSocketPtr;
	uint32_t currentFrame = 0;
	bool presenceTrackSent = false;

	auto StartWebSocket = [&]() {
		if (webSocketPtr) {
			webSocketPtr->close();
			webSocketPtr.reset();
		}
		presenceManager.Clear();
		chatManager.Clear();
		presenceTrackSent = false;
		webSocketPtr = std::make_unique<ix::WebSocket>();
		webSocketPtr->setUrl(Config::kSupabaseUrl);

		webSocketPtr->setOnMessageCallback([&](const ix::WebSocketMessagePtr& messagePtr) {
			if (messagePtr->type == ix::WebSocketMessageType::Open) {
				connectionState.SetStatus(RealtimeConnectionState::Status::Connected);
				webSocketPtr->sendText(MessageFactory::MakeJoinMessage(Config::kTopic, Config::kUserToken));
			} else if (messagePtr->type == ix::WebSocketMessageType::Message) {
				std::string txt = messagePtr->str;
				if (txt.find("phx_reply") != std::string::npos && txt.find("\"ok\"") != std::string::npos) {
					if (txt.find("\"ref\":\"1\"") != std::string::npos) {
						connectionState.SetJoined(true);
						if (!presenceTrackSent) {
							webSocketPtr->sendText(MessageFactory::MakePresenceTrackMessage(Config::kTopic, displayUserName));
							presenceTrackSent = true;
						}
					} else if (txt.find("\"ref\":\"hb\"") != std::string::npos) {
						connectionState.RecordHeartbeatReceived(static_cast<int32_t>(currentFrame));
					}
				}
				if (txt.find("presence_state") != std::string::npos) {
					std::vector<PresenceEntry> entries;
					PresenceParser::ParsePresenceState(txt, entries);
					for (auto& e : entries)
						presenceManager.AddUser(e.uniqueId, e.userName, currentFrame);
				}
				if (txt.find("presence_diff") != std::string::npos) {
					std::vector<PresenceEntry> joins, leaves;
					if (PresenceParser::ParsePresenceDiff(txt, joins, leaves)) {
						for (auto& j : joins)
							presenceManager.AddUser(j.uniqueId, j.userName, currentFrame);
						for (auto& l : leaves)
							presenceManager.RemoveUser(l.uniqueId, l.userName);
					}
				}
				ChatEntry ce;
				if (PresenceParser::ParseChatMessage(txt, ce))
					chatManager.AddMessage(ce.userName, ce.message, ce.messageId);
			} else if (messagePtr->type == ix::WebSocketMessageType::Error) {
				connectionState.SetError(messagePtr->errorInfo.reason);
			} else if (messagePtr->type == ix::WebSocketMessageType::Close) {
				connectionState.SetStatus(RealtimeConnectionState::Status::Closed);
			}
		});
		connectionState.SetStatus(RealtimeConnectionState::Status::Connecting);
		webSocketPtr->start();
	};

	while (Novice::ProcessMessage() == 0) {
		Novice::BeginFrame();
		memcpy(previousKeys, keys, 256);
		Novice::GetHitKeyStateAll(keys);
		++currentFrame;

		auto snapshot = connectionState.GetSnapshot();
		if (webSocketPtr && snapshot.joined) {
			if (static_cast<int32_t>(currentFrame) - snapshot.lastHeartbeatSentFrame >= Config::kHeartbeatIntervalFrames) {
				webSocketPtr->sendText(MessageFactory::MakeHeartbeatMessage());
				connectionState.RecordHeartbeatSent(currentFrame);
			}
		}

#ifdef USE_IMGUI
		ImGui::Begin("Status");
		if (ImGui::Button("Connect"))
			StartWebSocket();
		UI::DrawConnectionStatus(snapshot);
		if (snapshot.status == RealtimeConnectionState::Status::Connected) {
			UI::DrawJoinStatus(snapshot.joined);
			UI::DrawHeartbeatStatus(currentFrame, snapshot);
			UI::DrawPresenceInfo(presenceManager);
		}
		ImGui::End();

		if (snapshot.joined) {
			ImGui::Begin("Chat");
			if (UI::DrawChatWindow(chatManager, chatInputBuf)) {
				auto messageId = uuids::to_string(uuids::uuid_system_generator{}());
				webSocketPtr->sendText(MessageFactory::MakeChatMessage(Config::kTopic, displayUserName, chatInputBuf, messageId));
				chatManager.AddMessage(displayUserName, chatInputBuf, messageId);
				chatInputBuf[0] = '\0';
				ImGui::SetKeyboardFocusHere(-1);
			}
			ImGui::End();
		}
#endif
		Novice::EndFrame();
		if (keys[DIK_ESCAPE] && !previousKeys[DIK_ESCAPE])
			break;
	}

	if (webSocketPtr)
		webSocketPtr->close();
	ix::uninitNetSystem();
	Novice::Finalize();
	return 0;
}