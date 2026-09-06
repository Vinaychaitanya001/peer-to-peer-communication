#include <iostream>
#include <fstream>
#include <vector>
#include <string>
#include <iomanip>
#include <sstream>
#include <cstring>
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <openssl/sha.h>
#include <openssl/evp.h>
#include <set>
#include <mutex>
#include <random>
#include <thread>
#include <map>
#include <functional>
#include <atomic>
#include <memory>
#include <sys/stat.h>
#include <fcntl.h> // For ftruncate

using namespace std;

// Globals for peer-to-peer functionality
int g_seeder_port = 0;
mutex g_shared_files_mutex;
mutex g_print_mutex; // Mutex to synchronize console output
map<string, string> sharedFiles; // file_hash -> local_file_path

const size_t PIECE_SIZE = 512 * 1024; // 512 KB

struct PeerInfo {
    string ip;
    int port;
};

struct FileMetadata {
    size_t fileSize;
    string fileHash;
    vector<string> pieceHashes;
};

// --- Helper Functions ---

string sha1ToHex(const unsigned char* digest) {
    stringstream ss;
    for (int i = 0; i < SHA_DIGEST_LENGTH; i++) {
        ss << hex << setw(2) << setfill('0') << (int)digest[i];
    }
    return ss.str();
}

string computeBufferSHA1(const char* buffer, size_t size) {
    unsigned char digest[SHA_DIGEST_LENGTH];
    SHA1(reinterpret_cast<const unsigned char*>(buffer), size, digest);
    return sha1ToHex(digest);
}

FileMetadata processFile(const string& filePath) {
    ifstream infile(filePath, ios::binary);
    if (!infile) {
        throw runtime_error("Error: Could not open file " + filePath);
    }

    FileMetadata meta;
    meta.fileSize = 0;
    vector<char> buffer(PIECE_SIZE);
    SHA_CTX fileCtx;
    SHA1_Init(&fileCtx);

    while (true) {
        buffer.assign(PIECE_SIZE, 0);
        infile.read(buffer.data(), PIECE_SIZE);
        streamsize bytesRead = infile.gcount();
        if (bytesRead <= 0) break;

        meta.fileSize += bytesRead;
        unsigned char pieceDigest[SHA_DIGEST_LENGTH];
        SHA1(reinterpret_cast<unsigned char*>(buffer.data()), bytesRead, pieceDigest);
        meta.pieceHashes.push_back(sha1ToHex(pieceDigest));
        SHA1_Update(&fileCtx, buffer.data(), bytesRead);
    }

    unsigned char fileDigest[SHA_DIGEST_LENGTH];
    SHA1_Final(fileDigest, &fileCtx);
    meta.fileHash = sha1ToHex(fileDigest);
    return meta;
}

string receiveResponse(int sockfd) {
    uint32_t len_net;
    ssize_t n = recv(sockfd, &len_net, sizeof(len_net), MSG_WAITALL);
    if (n <= 0) return ""; 
    
    uint32_t len = ntohl(len_net);
    if (len == 0) return "";
    string buffer(len, '\0');

    n = recv(sockfd, buffer.data(), len, MSG_WAITALL);
    if (n <= 0) return ""; 
    
    return buffer;
}

bool sendMessage(int sockfd, const string& message) {
    uint32_t len = message.size();
    uint32_t len_net = htonl(len);
    if (send(sockfd, &len_net, sizeof(len_net), 0) != sizeof(len_net)) return false;
    if (send(sockfd, message.c_str(), len, 0) != (ssize_t)len) return false;
    return true;
}

// --- Seeder (File Serving) Functionality ---

void handle_piece_request(int peer_sock) {
    string request = receiveResponse(peer_sock);
    if (request.empty()) {
        close(peer_sock);
        return;
    }

    stringstream ss(request);
    string command, file_hash;
    size_t piece_index;
    ss >> command >> file_hash >> piece_index;

    if (command == "GET_PIECE") {
        string file_path;
        {
            lock_guard<mutex> lock(g_shared_files_mutex);
            if (sharedFiles.find(file_hash) == sharedFiles.end()) {
                close(peer_sock);
                return;
            }
            file_path = sharedFiles[file_hash];
        }

        ifstream infile(file_path, ios::binary);
        if (!infile) {
            close(peer_sock);
            return;
        }

        infile.seekg(piece_index * PIECE_SIZE, ios::beg);
        vector<char> buffer(PIECE_SIZE);
        buffer.assign(PIECE_SIZE, 0);

        infile.read(buffer.data(), PIECE_SIZE);
        streamsize bytesRead = infile.gcount();

        if (bytesRead > 0) {
            string piece_data(buffer.data(), bytesRead);
            sendMessage(peer_sock, piece_data);
        }
    }
    close(peer_sock);
}

void seeder_thread_func() {
    int server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd < 0) {
        perror("seeder socket");
        return;
    }

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(0);

    if (bind(server_fd, (sockaddr*)&addr, sizeof(addr)) < 0) {
        perror("seeder bind");      
        close(server_fd);
        return;
    }

    socklen_t len = sizeof(addr);
    getsockname(server_fd, (sockaddr*)&addr, &len);
    g_seeder_port = ntohs(addr.sin_port);
    cout << "[Seeder] Listening for peers on port " << g_seeder_port << endl;

    if (listen(server_fd, 10) < 0) {
        perror("seeder listen");
        close(server_fd);
        return;
    }

    while (true) {
        int peer_fd = accept(server_fd, nullptr, nullptr);
        if (peer_fd < 0) continue;
        thread(handle_piece_request, peer_fd).detach();
    }
    close(server_fd);
}

// --- Downloader (File Fetching) Functionality ---

struct DownloadState {
    string file_name;
    string file_hash;
    string dest_path;
    size_t file_size;
    vector<string> piece_hashes;
    vector<PeerInfo> peers;
    vector<atomic<int>> piece_status; // 0: needed, 1: in_progress, 2: done
    atomic<int> completed_pieces{0};

    DownloadState(int num_pieces) : piece_status(num_pieces) {
        for (int i = 0; i < num_pieces; ++i) {
            piece_status[i].store(0);
        }
    }
};

void download_worker(int worker_id, shared_ptr<DownloadState> state) {
    while (true) {
        int piece_idx = -1;
        for (size_t i = 0; i < state->piece_hashes.size(); ++i) {
            int expected = 0;
            if (state->piece_status[i].compare_exchange_strong(expected, 1)) {
                piece_idx = i;
                break;
            }
        }

        if (piece_idx == -1) break;

        bool success = false;
        for (size_t attempt = 0; attempt < state->peers.size() * 2; ++attempt) {
            // Using systematic round-robin peer selection
            const auto& peer = state->peers[attempt % state->peers.size()];
            
            {
                lock_guard<mutex> lock(g_print_mutex);
                cout << "[Worker " << worker_id << "] Attempting piece #" << piece_idx 
                     << " from peer " << peer.ip << ":" << peer.port << "...\n";
            }

            int peer_sock = socket(AF_INET, SOCK_STREAM, 0);
            if (peer_sock < 0) continue;

            sockaddr_in peer_addr{};
            peer_addr.sin_family = AF_INET;
            peer_addr.sin_port = htons(peer.port);
            inet_pton(AF_INET, peer.ip.c_str(), &peer_addr.sin_addr);

            if (connect(peer_sock, (sockaddr*)&peer_addr, sizeof(peer_addr)) < 0) {
                close(peer_sock);
                continue;
            }
            
            string request = "GET_PIECE " + state->file_hash + " " + to_string(piece_idx);
            if (!sendMessage(peer_sock, request)) {
                close(peer_sock);
                continue;
            }
            
            string piece_data = receiveResponse(peer_sock);
            close(peer_sock);

            if (piece_data.empty()) continue;

            if (computeBufferSHA1(piece_data.c_str(), piece_data.size()) == state->piece_hashes[piece_idx]) {
                {
                    lock_guard<mutex> lock(g_print_mutex);
                    cout << "[Worker " << worker_id << "] SUCCESS : Piece #" << piece_idx << " from " 
                         << peer.ip << ":" << peer.port << " verified.\n";
                }
                FILE* f = fopen(state->dest_path.c_str(), "r+b");
                if (f) {
                    fseek(f, piece_idx * PIECE_SIZE, SEEK_SET);
                    fwrite(piece_data.c_str(), 1, piece_data.size(), f);
                    fclose(f);
                }
                success = true;
                break; 
            } else {
                 lock_guard<mutex> lock(g_print_mutex);
                 cout << "[Worker " << worker_id << "] FAILED : Integrity check for piece #" << piece_idx 
                      << " from " << peer.ip << ":" << peer.port << ". Retrying...\n";
            }
        }

        if (success) {
            state->piece_status[piece_idx].store(2);
            int completed_count = state->completed_pieces.fetch_add(1) + 1;
            {
                lock_guard<mutex> lock(g_print_mutex);
                cout << "[Progress] " << completed_count << "/" << state->piece_hashes.size() << " pieces downloaded.\n";
            }
        } else {
            state->piece_status[piece_idx].store(0);
            this_thread::sleep_for(chrono::milliseconds(500));
            lock_guard<mutex> lock(g_print_mutex);
            cout << "[Worker " << worker_id << "] WARNING: Failed to download piece #" << piece_idx 
                 << " on this attempt. It will be retried later.\n";
        }
    }
}

// --- Main Application Logic ---

int main(int argc,char *argv[]) {
    if (argc < 3) {
        cerr << "Usage: " << argv[0] << " <IP:PORT> <tracker_info_file>\n";
        return 1;
    }
    
    srand(time(0)); 

    thread seeder(seeder_thread_func);
    seeder.detach();
    this_thread::sleep_for(chrono::milliseconds(100)); 

    string ip_port = argv[1];
    string ip;
    int port;
    size_t pos = ip_port.find(':');
    if (pos == string::npos) {
        cerr << "Error: Invalid format. Expected <IP:PORT>\n";
        return 1;
    }
    ip = ip_port.substr(0, pos);
    port = stoi(ip_port.substr(pos + 1));
    
    int sockfd = socket(AF_INET, SOCK_STREAM, 0);
    if (sockfd == -1) {
        cerr << "Socket creation failed\n";
        return 1;
    }

    sockaddr_in server_addr;
    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons(port);
    server_addr.sin_addr.s_addr = inet_addr(ip.c_str());

    if (connect(sockfd, (sockaddr*)&server_addr, sizeof(server_addr)) == -1) {
        cerr << "Connection to tracker failed\n";
        close(sockfd);
        return 1;
    }

    cout << "Connected to tracker at " << ip << ":" << port << "\n";

    string input;
    while (cout << "Enter command: ", getline(cin, input)) {
        if (input.empty()) continue;
        if (input == "exit") {
            cout << "Exiting client...\n";
            break;
        }

        if (input.rfind("upload_file", 0) == 0) {
            stringstream ss(input);
            string cmd, groupId, filePath;
            ss >> cmd >> groupId >> filePath;

            if (groupId.empty() || filePath.empty()) {
                cerr << "Usage: upload_file <group_id> <file_path>\n";
                continue;
            }

            try {
                FileMetadata meta = processFile(filePath);
                
                stringstream msg;
                msg << "upload_file " << groupId << " " << filePath.substr(filePath.find_last_of("/\\") + 1) << " "
                    << meta.fileSize << " " << meta.fileHash << " " << g_seeder_port;

                for (auto& ph : meta.pieceHashes) msg << " " << ph;

                sendMessage(sockfd, msg.str());
                string response = receiveResponse(sockfd);
                cout << response << "\n";
                
                if (response.find("[Error]") == string::npos) {
                    lock_guard<mutex> lock(g_shared_files_mutex);
                    sharedFiles[meta.fileHash] = filePath;
                }
            } catch (const exception& e) {
                cerr << e.what() << endl;
            }
            continue;
        }
        else if (input.rfind("download_file", 0) == 0) {
            stringstream ss(input);
            string cmd, group_id, file_path, dest_path; 
            ss >> cmd >> group_id >> file_path >> dest_path;
            if (group_id.empty() || file_path.empty() || dest_path.empty()) {
                cerr << "Usage: download_file <group_id> <file_name> <destination_path>\n";
                continue;
            }

            string file_name_only = file_path.substr(file_path.find_last_of("/\\") + 1);
            sendMessage(sockfd, "download_file " + group_id + " " + file_name_only);
            string response = receiveResponse(sockfd);
            
            if (response.find("[Error]") != string::npos) {
                cout << response << endl;
                continue;
            }
            
            stringstream resp_ss(response);
            size_t file_size;
            string file_hash;
            resp_ss >> file_size >> file_hash;

            vector<PeerInfo> peers;
            vector<string> piece_hashes;
            string token;

            while(resp_ss >> token && token != "##") {
                size_t c_pos = token.find(':');
                if (c_pos != string::npos) {
                    peers.push_back({token.substr(0, c_pos), stoi(token.substr(c_pos + 1))});
                }
            }
            while(resp_ss >> token) {
                piece_hashes.push_back(token);
            }
            
            if (peers.empty()) {
                cout << "[Error] No peers are currently seeding this file.\n";
                continue;
            }

            auto state = make_shared<DownloadState>(piece_hashes.size());
            state->file_name = file_name_only; 
            state->file_size = file_size;
            state->file_hash = file_hash;
            state->dest_path = dest_path;
            state->peers = peers;
            state->piece_hashes = piece_hashes;
            
            FILE* f = fopen(dest_path.c_str(), "wb");
            if(f) {
                if (ftruncate(fileno(f), file_size) != 0) {
                    perror("ftruncate");
                }
                fclose(f);
            } else {
                perror("fopen for truncate");
                continue;
            }

            cout << "[Downloader] Starting download for " << file_name_only << " (" << file_size << " bytes) from " 
                 << state->peers.size() << " peer(s).\n";

            vector<thread> workers;
            int num_workers = min(10, (int)state->peers.size() * 2); 
            for (int i = 0; i < num_workers; ++i) {
                workers.emplace_back(download_worker, i + 1, state);
            }

            for (auto& t : workers) t.join();

            if (state->completed_pieces.load() == state->piece_hashes.size()) {
                cout << "[Downloader] Download complete. Verifying final file...\n";
                try {
                    FileMetadata final_meta = processFile(dest_path);
                    if (final_meta.fileHash == state->file_hash) {
                        cout << "[Success] File integrity verified successfully!\n";
                        lock_guard<mutex> lock(g_shared_files_mutex);
                        sharedFiles[state->file_hash] = dest_path;
                        
                        stringstream msg;
                        msg << "upload_file " << group_id << " " << file_name_only << " " 
                            << state->file_size << " " << state->file_hash << " " << g_seeder_port;
                        for(const auto& ph : state->piece_hashes) {
                            msg << " " << ph;
                        }
                        sendMessage(sockfd, msg.str());
                        cout << receiveResponse(sockfd) << endl;

                    } else {
                        cout << "[Error] Final file hash mismatch! The file may be corrupt.\n";
                        cout << "Expected: " << state->file_hash << "\n";
                        cout << "Got:      " << final_meta.fileHash << "\n";
                    }
                } catch (const exception& e) {
                    cerr << "[Error] Could not verify final file: " << e.what() << endl;
                }
            } else {
                 cout << "[Error] Download failed. Only " << state->completed_pieces.load() 
                      << "/" << state->piece_hashes.size() << " pieces were retrieved successfully.\n";
            }
            continue;
        }

        if (!sendMessage(sockfd, input)) {
            perror("send message failed");
            break;
        }
        string response = receiveResponse(sockfd);
        cout << response << "\n";
    }

    close(sockfd);
    return 0;
}