#include <iostream>
#include <fstream>
#include <sstream>
#include <string>
#include <vector>
#include <thread>
#include <unordered_map>
#include <mutex>
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <unordered_set>
#include <chrono>

using namespace std;

// Data Structures
struct FileMetadata {
    string file_name;
    size_t file_size;
    string file_hash;
    vector<string> piece_hashes;
    unordered_set<string> peers;
};

struct PeerEndpoint {
    string ip;
    int port;
    time_t last_seen;
};

struct TrackerInfo {
    string ip;
    int port;
};

struct Group {
    string owner;
    unordered_set<string> members;
    unordered_set<string> requests;
};

// Global State
unordered_map<string, string> users;
mutex users_mutex;

unordered_map<string, Group> groups;
mutex groups_mutex;

unordered_map<string, unordered_map<string, FileMetadata>> files;
mutex files_mutex;

unordered_map<string, PeerEndpoint> user_endpoints;
mutex user_endpoint_mutex;

vector<string> command_log;
mutex command_log_mutex;

int peer_fd = -1;
mutex peer_fd_mutex;

#define BACKLOG 5
const string PEER_HELLO = "__PEER_HELLO__";
const string EXEC_AS_MARKER = "__EXEC_AS__";

// Helper Functions
static bool send_all(int fd, const void* data, size_t n) {
    const char* p = static_cast<const char*>(data);
    size_t sent = 0;
    while (sent < n) {
        ssize_t rc = send(fd, p + sent, n - sent, 0);
        if (rc <= 0) return false;
        sent += static_cast<size_t>(rc);
    }
    return true;
}

ssize_t read_exactly(int sock, void* buffer, size_t n) {
    size_t total = 0;
    char* buf = static_cast<char*>(buffer);
    while (total < n) {
        ssize_t bytes = recv(sock, buf + total, n - total, 0);
        if (bytes <= 0) return -1;
        total += bytes;
    }
    return static_cast<ssize_t>(total);
}

void send_response_to_client(int client_sock, const string &response) {
    if (client_sock == -1) return;
    uint32_t len_net = htonl(static_cast<uint32_t>(response.size()));
    if (!send_all(client_sock, &len_net, sizeof(len_net)) ||
        !send_all(client_sock, response.data(), response.size())) {
        cerr << "[Error] Failed to send response to client\n";
    }
}

void send_full_state(int sock) {
    lock_guard<mutex> lock(command_log_mutex);
    for (const auto &cmd : command_log) {
        uint32_t msg_len = htonl(static_cast<uint32_t>(cmd.size()));
        if (!send_all(sock, &msg_len, sizeof(msg_len)) || !send_all(sock, cmd.data(), cmd.size())) {
            perror("send full state");
            return;
        }
    }
    cout << "[Tracker] Full state log sent (" << command_log.size() << " commands)\n";
}

// Main Client Handler
void handle_client(int client_sock, bool is_peer_initial, sockaddr_in client_addr) {
    bool is_peer = is_peer_initial;
    bool first_message = true;
    string logged_in_user = "";

    while (true) {
        uint32_t len_net;
        if (read_exactly(client_sock, &len_net, sizeof(len_net)) <= 0) {
            cout << "Client disconnected\n";
            if (!logged_in_user.empty()) {
                lock_guard<mutex> lock(user_endpoint_mutex);
                user_endpoints.erase(logged_in_user);
            }
            break;
        }

        uint32_t len = ntohl(len_net);
        string message(len, '\0');
        if (read_exactly(client_sock, &message[0], len) <= 0) {
            cout << "Client disconnected during message\n";
            if (!logged_in_user.empty()) {
                lock_guard<mutex> lock(user_endpoint_mutex);
                user_endpoints.erase(logged_in_user);
            }
            break;
        }
        cout << "Received raw message: " << message << "\n";

        if (first_message) {
            first_message = false;
            if (!is_peer && message.rfind(PEER_HELLO, 0) == 0) {
                is_peer = true;
                cout << "[Tracker] Peer handshake received; marking socket as peer\n";
                send_full_state(client_sock);
                continue;
            }
        }
        
        string command_user = logged_in_user;
        string original_message = message; 

        if (is_peer && message.rfind(EXEC_AS_MARKER, 0) == 0) {
            istringstream iss(message);
            string marker, username;
            iss >> marker >> username;
            command_user = username;

            size_t pos = message.find(username);
            if (pos != string::npos) {
                 message = message.substr(pos + username.length() + 1);
            }
        }
        
        istringstream iss(message);
        string word;
        vector<string> tokens;
        while (iss >> word) {
            tokens.push_back(word);
        }

        if (tokens.empty()) continue;
        string command = tokens[0];
        
        // Command Handlers
        if (command == "create_user") {
            string response;
            if (tokens.size() >= 3) {
                string user = tokens[1];
                string password = tokens[2];
                bool created = false;
                {
                    lock_guard<mutex> lock(users_mutex);
                    if (users.count(user)) {
                        if (!is_peer) {
                           response = "[Error] User already exists.";
                           cout << response << "\n";
                        }
                    } else {
                        users[user] = password;
                        response = "[Tracker] Created user: " + user;
                        cout << response << "\n";
                        created = true;
                    }
                }
                if (!is_peer && created) {
                    lock_guard<mutex> lock(peer_fd_mutex);
                    if (peer_fd != -1) {
                         uint32_t msg_len = htonl(static_cast<uint32_t>(original_message.size()));
                         send_all(peer_fd, &msg_len, sizeof(msg_len));
                         send_all(peer_fd, original_message.data(), original_message.size());
                    }
                    lock_guard<mutex> log_lock(command_log_mutex);
                    command_log.push_back(original_message);
                }
            } else {
                response = "[Error] create_user requires <user_id> <password>";
                cout << response << "\n";
            }
            if (!is_peer) send_response_to_client(client_sock, response);
        }
        else if (command == "login") {
            string response;
            if (tokens.size() >= 3) {
                string user = tokens[1];
                string password = tokens[2];
                lock_guard<mutex> lock(users_mutex);
                auto it = users.find(user);
                if (it == users.end()) {
                    response = "[Error] No such user: " + user;
                } else if (it->second != password) {
                    response = "[Error] Incorrect password for user: " + user;
                } else {
                    logged_in_user = user;
                    response = "[Tracker] User logged in successfully: " + user;
                }
                cout << response << "\n";
            } else {
                response = "[Error] login requires <user_id> <password>";
                cout << response << "\n";
            }
            if (!is_peer) send_response_to_client(client_sock, response);
        }
        else if (command == "create_group") {
            string response;
            if (command_user.empty()) {
                response = "[Error] Must be logged in to create a group";
            } else if (tokens.size() >= 2) {
                string group_id = tokens[1];
                bool created = false;
                {
                    lock_guard<mutex> lock(groups_mutex);
                    if (groups.count(group_id)) {
                        if (!is_peer) response = "[Error] Group already exists: " + group_id;
                    } else {
                        Group g;
                        g.owner = command_user;
                        g.members.insert(command_user);
                        groups[group_id] = g;
                        response = "[Tracker] Group created: " + group_id + " by owner " + command_user;
                        created = true;
                    }
                }
                if (!is_peer && created) {
                    lock_guard<mutex> lock(peer_fd_mutex);
                    if (peer_fd != -1) {
                        string fwd_msg = EXEC_AS_MARKER + " " + logged_in_user + " " + original_message;
                        uint32_t msg_len = htonl(static_cast<uint32_t>(fwd_msg.size()));
                        send_all(peer_fd, &msg_len, sizeof(msg_len));
                        send_all(peer_fd, fwd_msg.data(), fwd_msg.size());
                    }
                    lock_guard<mutex> log_lock(command_log_mutex);
                    command_log.push_back(original_message);
                }
            } else {
                response = "[Error] create_group requires <group_id>";
            }
            cout << response << "\n";
            if (!is_peer) send_response_to_client(client_sock, response);
        }
        else if (command == "accept_request") {
            string response;
            if (command_user.empty()) {
                response = "[Error] Must be logged in";
            } else if (tokens.size() >= 3) {
                string group_id = tokens[1];
                string user_to_add = tokens[2];
                bool accepted = false;
                {
                    lock_guard<mutex> lock(groups_mutex);
                    auto it = groups.find(group_id);
                    if (it == groups.end()) {
                        response = "[Error] Group does not exist: " + group_id;
                    } else if (it->second.owner != command_user) {
                        response = "[Error] Only the owner can accept requests";
                    } else if (it->second.requests.find(user_to_add) == it->second.requests.end()) {
                        if (!is_peer) response = "[Error] No such request from " + user_to_add;
                    } else {
                        it->second.requests.erase(user_to_add);
                        it->second.members.insert(user_to_add);
                        response = "[Tracker] " + user_to_add + " added to group " + group_id;
                        accepted = true;
                    }
                }
                if (!is_peer && accepted) {
                    lock_guard<mutex> lock(peer_fd_mutex);
                    if (peer_fd != -1) {
                        string fwd_msg = EXEC_AS_MARKER + " " + logged_in_user + " " + original_message;
                        uint32_t msg_len = htonl(static_cast<uint32_t>(fwd_msg.size()));
                        send_all(peer_fd, &msg_len, sizeof(msg_len));
                        send_all(peer_fd, fwd_msg.data(), fwd_msg.size());
                    }
                    lock_guard<mutex> log_lock(command_log_mutex);
                    command_log.push_back(original_message);
                }
            } else {
                response = "[Error] accept_request requires <group_id> <user_id>";
            }
            cout << response << "\n";
            if (!is_peer) send_response_to_client(client_sock, response);
        }
        else if (command == "list_requests") {
            string response;
            if (command_user.empty()) {
                response = "[Error] Must be logged in";
            } else if (tokens.size() >= 2) {
                string group_id = tokens[1];
                lock_guard<mutex> lock(groups_mutex);
                auto it = groups.find(group_id);
                if (it == groups.end()) {
                    response = "[Error] Group does not exist: " + group_id;
                } else if (it->second.owner != command_user) { 
                    response = "[Error] Only the owner can list requests";
                } else {
                    response = "[Tracker] Pending requests for group " + group_id + ": ";
                    if (it->second.requests.empty()) {
                        response += "None";
                    } else {
                        for (const auto& user : it->second.requests) {
                            response += user + " ";
                        }
                    }
                }
            } else {
                response = "[Error] list_requests requires <group_id>";
            }
            cout << response << "\n";
            if (!is_peer) send_response_to_client(client_sock, response);
        }
        else if (command == "join_group") {
            string response;
            if (command_user.empty()) {
                response = "[Error] Must be logged in to join a group";
            } else if (tokens.size() >= 2) {
                string group_id = tokens[1];
                bool requested = false;
                {
                    lock_guard<mutex> lock(groups_mutex);
                    auto it = groups.find(group_id);
                    if (it == groups.end()) {
                        response = "[Error] Group does not exist: " + group_id;
                    } else if (it->second.requests.count(command_user) || it->second.members.count(command_user)) {
                         if (!is_peer) response = "[Error] You are already a member or have a pending request.";
                    } else {
                        it->second.requests.insert(command_user);
                        response = "[Tracker] Join request for group " + group_id + " submitted.";
                        requested = true;
                    }
                }
                if (!is_peer && requested) {
                    lock_guard<mutex> lock(peer_fd_mutex);
                    if (peer_fd != -1) {
                        string fwd_msg = EXEC_AS_MARKER + " " + logged_in_user + " " + original_message;
                        uint32_t msg_len = htonl(static_cast<uint32_t>(fwd_msg.size()));
                        send_all(peer_fd, &msg_len, sizeof(msg_len));
                        send_all(peer_fd, fwd_msg.data(), fwd_msg.size());
                    }
                    lock_guard<mutex> log_lock(command_log_mutex);
                    command_log.push_back(original_message);
                }
            } else {
                response = "[Error] join_group requires <group_id>";
            }
            cout << response << "\n";
            if (!is_peer) send_response_to_client(client_sock, response);
        }
        else if (command == "leave_group") {
            string response;
            if (command_user.empty()) {
                response = "[Error] Must be logged in to leave a group";
            } else if (tokens.size() >= 2) {
                string group_id = tokens[1];
                bool left = false;
                {
                    lock_guard<mutex> lock(groups_mutex);
                    auto it = groups.find(group_id);
                    if (it == groups.end()) {
                        response = "[Error] Group does not exist: " + group_id;
                    } else if (it->second.owner == command_user) {
                        response = "[Error] Owner cannot leave the group; please delete it instead.";
                    } else if (!it->second.members.count(command_user)) {
                        if (!is_peer) response = "[Error] You are not a member of this group.";
                    } else {
                        it->second.members.erase(command_user);
                        response = "[Tracker] " + command_user + " left group " + group_id;
                        left = true;
                    }
                }
                if (!is_peer && left) {
                    lock_guard<mutex> lock(peer_fd_mutex);
                    if (peer_fd != -1) {
                        string fwd_msg = EXEC_AS_MARKER + " " + logged_in_user + " " + original_message;
                        uint32_t msg_len = htonl(static_cast<uint32_t>(fwd_msg.size()));
                        send_all(peer_fd, &msg_len, sizeof(msg_len));
                        send_all(peer_fd, fwd_msg.data(), fwd_msg.size());
                    }
                    lock_guard<mutex> log_lock(command_log_mutex);
                    command_log.push_back(original_message);
                }
            } else {
                response = "[Error] leave_group requires <group_id>";
            }
            cout << response << "\n";
            if (!is_peer) send_response_to_client(client_sock, response);
        }
        else if (command == "list_groups") {
            string response;
            lock_guard<mutex> lock(groups_mutex);
            if (groups.empty()) {
                response = "[Tracker] No groups exist.";
            } else {
                response = "[Tracker] Available groups: ";
                for (const auto& pair : groups) {
                    response += pair.first + " ";
                }
            }
            cout << response << "\n";
            if (!is_peer) send_response_to_client(client_sock, response);
        }
        else if (command == "upload_file") {
            string response;
            if (command_user.empty()) {
                response = "[Error] Must be logged in to upload a file";
            } else if (tokens.size() < 6) { 
                response = "[Error] upload_file requires <group_id> <file_name> <file_size> <file_hash> <listening_port> <piece_hashes...>";
            } else {
                string group_id = tokens[1];
                string file_name = tokens[2];
                size_t file_size = stoull(tokens[3]);
                string file_hash = tokens[4];
                int listening_port = stoi(tokens[5]); 
                vector<string> piece_hashes(tokens.begin() + 6, tokens.end());
                bool uploaded = false;
                
                bool allowed = false;
                {
                    lock_guard<mutex> lock(groups_mutex);
                    auto it = groups.find(group_id);
                    if (it != groups.end() && it->second.members.count(command_user)) {
                        allowed = true;
                    } else {
                        response = "[Error] You are not a member of group " + group_id;
                    }
                }

                if (allowed) {
                    string peer_ip = inet_ntoa(client_addr.sin_addr);
                    {
                        lock_guard<mutex> lock(user_endpoint_mutex);
                        user_endpoints[command_user] = {peer_ip, listening_port, time(nullptr)};
                        cout << "[Tracker] Updated endpoint for " << command_user << " to " << peer_ip << ":" << listening_port << "\n";
                    }

                    lock_guard<mutex> lock(files_mutex);
                    auto& group_files = files[group_id];
                    if (!group_files.count(file_hash)) {
                        FileMetadata meta{file_name, file_size, file_hash, piece_hashes, {}};
                        meta.peers.insert(command_user);
                        group_files[file_hash] = move(meta);
                        response = "[Tracker] File " + file_name + " uploaded to group " + group_id;
                        uploaded = true; 
                    } else {
                        group_files[file_hash].peers.insert(command_user);
                        response = "[Tracker] You are now seeding file: " + file_name;
                        uploaded = true;
                    }
                }

                if (!is_peer && uploaded) {
                    lock_guard<mutex> lock(peer_fd_mutex);
                    if (peer_fd != -1) {
                        string fwd_msg = EXEC_AS_MARKER + " " + logged_in_user + " " + original_message;
                        uint32_t msg_len = htonl(static_cast<uint32_t>(fwd_msg.size()));
                        send_all(peer_fd, &msg_len, sizeof(msg_len));
                        send_all(peer_fd, fwd_msg.data(), fwd_msg.size());
                    }
                    lock_guard<mutex> log_lock(command_log_mutex);
                    command_log.push_back(original_message);
                }
            }
            cout << response << "\n";
            if (!is_peer) send_response_to_client(client_sock, response);
        }
        else if (command == "list_files") {
            string response;
            if (command_user.empty()) {
                response = "[Error] Must be logged in to list files";
            } else if (tokens.size() < 2) {
                response = "[Error] list_files requires <group_id>";
            } else {
                string group_id = tokens[1];
                bool allowed = false;
                {
                    lock_guard<mutex> lock(groups_mutex);
                    auto it = groups.find(group_id);
                    if (it != groups.end() && it->second.members.count(command_user)) {
                        allowed = true;
                    } else {
                        response = "[Error] You are not a member of group " + group_id;
                    }
                }

                if (allowed) {
                    lock_guard<mutex> lock(files_mutex);
                    auto it = files.find(group_id);
                    if (it == files.end() || it->second.empty()) {
                        response = "[Tracker] No files in group " + group_id;
                    } else {
                        stringstream ss;
                        ss << "[Tracker] Files in group " << group_id << ":\n";
                        for (const auto& pair : it->second) {
                            ss << " - " << pair.second.file_name << " (Peers: " << pair.second.peers.size() << ")\n";
                        }
                        response = ss.str();
                    }
                }
            }
            cout << response << "\n";
            if (!is_peer) send_response_to_client(client_sock, response);
        }
        else if (command == "download_file") {
            string response;
            if (command_user.empty()) {
                response = "[Error] Must be logged in";
            } else if (tokens.size() < 3) {
                response = "[Error] download_file requires <group_id> <file_name>";
            } else {
                string group_id = tokens[1];
                string file_name = tokens[2];
                bool is_member = false;
                {
                    lock_guard<mutex> lock(groups_mutex);
                    auto it = groups.find(group_id);
                    if (it != groups.end() && it->second.members.count(command_user)) {
                        is_member = true;
                    } else {
                        response = "[Error] You are not a member of group " + group_id;
                    }
                }

                if (is_member) {
                    lock_guard<mutex> lock_f(files_mutex);
                    lock_guard<mutex> lock_u(user_endpoint_mutex);
                    
                    auto it_group_files = files.find(group_id);
                    if (it_group_files == files.end()) {
                        response = "[Error] No files in this group.";
                    } else {
                        const FileMetadata* target_file = nullptr;
                        for (const auto& file_pair : it_group_files->second) {
                            if (file_pair.second.file_name == file_name) {
                                target_file = &file_pair.second;
                                break;
                            }
                        }

                        if (target_file == nullptr) {
                            response = "[Error] File not found in group.";
                        } else {
                            stringstream ss;
                            ss << target_file->file_size << " " << target_file->file_hash;
                            
                            for (const auto& user_peer : target_file->peers) {
                                if (user_endpoints.count(user_peer)) {
                                    const auto& ep = user_endpoints.at(user_peer);
                                    ss << " " << ep.ip << ":" << ep.port;
                                }
                            }
                            
                            ss << " ##";
                            
                            for (const auto& p_hash : target_file->piece_hashes) {
                                ss << " " << p_hash;
                            }
                            response = ss.str();
                        }
                    }
                }
            }
            cout << response << "\n";
            if (!is_peer) send_response_to_client(client_sock, response);
        }
        else if (command == "logout") {
            string response;
            if (logged_in_user.empty()) {
                response = "[Error] No user is currently logged in";
            } else {
                response = "[Tracker] User " + logged_in_user + " logged out.";
                lock_guard<mutex> lock(user_endpoint_mutex);
                user_endpoints.erase(logged_in_user);
                logged_in_user.clear();
            }
            cout << response << "\n";
            if (!is_peer) send_response_to_client(client_sock, response);
        }
        else {
            string response = "[Error] Unknown command: " + command;
            cout << response << "\n";
            if (!is_peer) send_response_to_client(client_sock, response);
        }
    }
    close(client_sock);
}

// Main Function
int main(int argc, char* argv[]) {
    if (argc < 3) {
        cerr << "Usage: " << argv[0] << " <tracker_info_file> <tracker_no>\n";
        return 1;
    }

    string filename = argv[1];
    int tracker_no = stoi(argv[2]);

    vector<TrackerInfo> trackers;
    ifstream infile(filename);
    if (!infile) {
        cerr << "Error: Could not open " << filename << "\n";
        return 1;
    }

    string line;
    while (getline(infile, line)) {
        if (line.empty()) continue;
        stringstream ss(line);
        string ip, port_str;
        if (getline(ss, ip, ':') && getline(ss, port_str)) {
            trackers.push_back({ip, stoi(port_str)});
        }
    }

    if (tracker_no < 1 || tracker_no > (int)trackers.size()) {
        cerr << "Error: Invalid tracker_no " << tracker_no << "\n";
        return 1;
    }

    TrackerInfo my_info = trackers[tracker_no - 1];
    cout << "[Tracker] Starting as Tracker " << tracker_no
         << " -> IP: " << my_info.ip << ", Port: " << my_info.port << "\n";

    TrackerInfo peer_info;
    if (trackers.size() > 1) {
        peer_info = trackers[(tracker_no % trackers.size())];
    }

    cout << "[Tracker] Peer is at " << peer_info.ip << ":" << peer_info.port << "\n";

    thread server_thread([&]() {
        int server_fd = socket(AF_INET, SOCK_STREAM, 0);
        if (server_fd < 0) { perror("socket"); exit(EXIT_FAILURE); }

        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = inet_addr(my_info.ip.c_str());
        address.sin_port = htons(my_info.port);
        
        int opt = 1;
        setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

        if (bind(server_fd, (struct sockaddr*)&address, sizeof(address)) < 0) {
            perror("bind"); close(server_fd); exit(EXIT_FAILURE);
        }
        if (listen(server_fd, BACKLOG) < 0) {
            perror("listen"); close(server_fd); exit(EXIT_FAILURE);
        }
        cout << "[Tracker] Listening on " << my_info.ip << ":" << my_info.port << "\n";

        while (true) {
            sockaddr_in client_addr{};
            socklen_t client_len = sizeof(client_addr);
            int client_fd = accept(server_fd, (sockaddr*)&client_addr, &client_len);
            if (client_fd < 0) { perror("accept"); continue; }

            cout << "Client connected from " << inet_ntoa(client_addr.sin_addr) << ":" << ntohs(client_addr.sin_port) << "\n";
            thread t(handle_client, client_fd, false, client_addr);
            t.detach();
        }
        close(server_fd);
    });
    
    if (trackers.size() > 1) {
        thread peer_connector_thread([&]() {
            while (true) {
                int temp_peer_fd = socket(AF_INET, SOCK_STREAM, 0);
                if (temp_peer_fd < 0) { perror("peer socket"); exit(EXIT_FAILURE); }

                sockaddr_in peer_addr{};
                peer_addr.sin_family = AF_INET;
                peer_addr.sin_port = htons(peer_info.port);
                inet_pton(AF_INET, peer_info.ip.c_str(), &peer_addr.sin_addr);

                if (connect(temp_peer_fd, (sockaddr*)&peer_addr, sizeof(peer_addr)) == 0) {
                    cout << "Connected to peer tracker at " << peer_info.ip << ":" << peer_info.port << endl;
                    
                    {
                        lock_guard<mutex> lock(peer_fd_mutex);
                        peer_fd = temp_peer_fd;
                    }
                    
                    string hello = PEER_HELLO + " " + to_string(tracker_no) + " " + my_info.ip + ":" + to_string(my_info.port);
                    uint32_t msg_len = htonl(static_cast<uint32_t>(hello.size()));
                    if (!send_all(peer_fd, &msg_len, sizeof(msg_len)) || !send_all(peer_fd, hello.data(), hello.size())) {
                       cerr << "[Error] Failed to send peer handshake\n";
                    } else {
                       send_full_state(peer_fd);
                       handle_client(peer_fd, true, {});
                    }
                    
                    cout << "Peer disconnected. Retrying...\n";
                    lock_guard<mutex> lock(peer_fd_mutex);
                    close(peer_fd);
                    peer_fd = -1;

                } else {
                    close(temp_peer_fd);
                }
                this_thread::sleep_for(chrono::seconds(2));
            }
        });
        peer_connector_thread.detach();
    }


    server_thread.join();
    return 0;
}