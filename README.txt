# Peer-to-Peer Distributed File Sharing System

This document outlines the implementation details for the Peer-to-Peer Distributed File Sharing System, developed for AOS Assignment 3[cite: 4]. The system features a decentralized file transfer mechanism coordinated by a dual-tracker system for metadata management[cite: 4].

## 1. Compilation Instructions

To compile the system, you must have `g++` and the OpenSSL library installed.

* Compile Tracker:
  g++ tracker.cpp -o tracker -pthread[cite: 2]
* Compile Client:
  g++ client.cpp -o client -pthread -lcrypto[cite: 1]

## 2. Execution Instructions

The system requires tracker configuration details stored in a text file (e.g., `tracker_info.txt`)[cite: 2].

* Format of `tracker_info.txt`:
  127.0.0.1:8000
  127.0.0.1:8001
  [cite: 3]

* Run Trackers:
  Execute the trackers with the info file and their respective tracker number (1 or 2)[cite: 2]:
  ./tracker tracker_info.txt 1[cite: 2]
  ./tracker tracker_info.txt 2[cite: 2]

* Run Client:
  Execute the client by providing its IP and Port, followed by the tracker info file[cite: 1]:
  ./client 127.0.0.1:9000 tracker_info.txt[cite: 1]

## 3. Architectural Overview

The system operates on a peer-to-peer model consisting of two main components:
* Tracker System: Two tracker servers maintain synchronized state information regarding users, groups, file metadata, and peer endpoints[cite: 2, 4]. They do not store file data[cite: 4].
* Client System: Clients act as both downloaders and seeders[cite: 4]. They communicate with trackers for authentication and metadata, and connect directly to other clients via TCP sockets to transfer 512 KB file pieces[cite: 1, 4].

## 4. Key Algorithms Implemented

### Piece Selection Strategy
* Files are divided into pieces of exactly 512 KB[cite: 1, 4].
* The client utilizes a multi-threaded worker model to download file pieces concurrently[cite: 1, 4].
* Worker threads claim available pieces using atomic variables to prevent duplicate downloads[cite: 1].
* For peer selection, the system implements a systematic round-robin approach, attempting to fetch a piece from the available peers in a distributed manner[cite: 1].

### Tracker Synchronization
* The two-tracker system ensures state consistency through a direct TCP connection[cite: 2, 4].
* Upon connection, trackers perform a handshake using a `__PEER_HELLO__` marker and exchange full state logs[cite: 2].
* State-mutating commands (e.g., creating groups, uploading files) are forwarded to the peer tracker using an `__EXEC_AS__` marker to execute the command on behalf of the original user[cite: 2].

### File Integrity Verification
* The system uses SHA1 hashing to verify data integrity[cite: 1, 4].
* During upload, the client calculates a hash for each 512 KB piece and a final hash for the entire file, sending these to the tracker[cite: 1].
* During download, each piece is hashed upon receipt and compared against the expected piece hash; failed pieces are discarded and retried[cite: 1, 4].
* Once all pieces are complete, the final file hash is verified against the tracker's record[cite: 1].

## 5. Data Structures and Rationale

* Tracker State (`unordered_map`): The tracker heavily utilizes `unordered_map` for storing users, groups, files, and user endpoints[cite: 2]. This allows for average O(1) time complexity for lookups, which is essential for quickly processing client requests[cite: 2].
* Client Download State (`DownloadState` struct): This structure safely manages concurrent downloads[cite: 1]. It uses a `vector<atomic<int>>` to track the status of each piece (0: needed, 1: in_progress, 2: done)[cite: 1]. Atomic variables prevent race conditions without the overhead of heavy mutex locking on individual pieces[cite: 1].
* Thread Pools: The client spins up to 10 worker threads per file download to handle simultaneous peer connections efficiently[cite: 1].

## 6. Network Protocol Design

* All communication operates over custom TCP sockets[cite: 1, 2, 4].
* Message Framing: To handle partial transmissions, every message is prefixed with a 4-byte (32-bit) unsigned integer representing the payload length, sent in network byte order[cite: 1, 2].
* Command Structure: Messages are sent as space-separated string tokens (e.g., `upload_file <group_id> <file_path>`)[cite: 1, 2].

## 7. Assumptions and Limitations

* Assumptions: It is assumed that files to be shared exist on the disk and that clients have the necessary read/write permissions for destination paths[cite: 1].
* Limitations: While the assignment specifications request `show_downloads` and `stop_share` commands[cite: 4], these are not currently implemented in the client logic[cite: 1]. The system logs progress to the console during active downloads instead[cite: 1].

## 8. Testing Procedures

1. Tracker Initialization: Start both trackers using the provided `tracker_info.txt` on separate terminals to verify they bind successfully to ports 8000 and 8001[cite: 2, 3].
2. User Flow Testing: Connect a client and test the `create_user` and `login` commands[cite: 1, 2].
3. Group Operations: Test `create_group`, `join_group` from a secondary client, `list_requests` from the owner, and `accept_request`[cite: 1, 2].
4. File Transfer Verification:
   * Upload a file using `upload_file <group> <file>` from Client A[cite: 1, 2].
   * Use `list_files <group>` on Client B to ensure metadata synced properly[cite: 1, 2].
   * Download the file on Client B using `download_file <group> <file_name> <dest>`[cite: 1, 2].
5. Integrity & Concurrency: Verify the console output to ensure piece integrity checks pass and the final file hash matches[cite: 1]. Test with a file larger than 512 KB to ensure multiple piece threads activate[cite: 1, 4].
