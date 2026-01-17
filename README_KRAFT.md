# How to Run Kafka without Zookeeper (KRaft Mode)

Modern versions of Kafka (2.8+) support running without Zookeeper using **KRaft (Kafka Raft Metadata) mode**.

## Prerequisites
- You must have Kafka downloaded and extracted.
- You need to know the path to your Kafka installation directory.

## Step-by-Step Instructions (Windows)

Open a PowerShell terminal inside your **Kafka installation directory** (not this project directory) and run the following commands:

### 1. Generate a Cluster UUID
First, generate a unique ID for your cluster.
```powershell
.\bin\windows\kafka-storage.bat random-uuid
```
*Copy the UUID string that is output (e.g., `M1x2y3z4...`).*

### 2. Format Log Directories
Use the UUID from step 1 to format the storage directories. Replace `<UUID>` with your actual ID.
```powershell
.\bin\windows\kafka-storage.bat format -t <UUID> -c .\config\kraft\server.properties
```
*Example:* `.\bin\windows\kafka-storage.bat format -t M1x2y3z4 -c .\config\kraft\server.properties`

### 3. Start Kafka Server
Now start Kafka using the KRaft configuration file instead of the standard one.
```powershell
.\bin\windows\kafka-server-start.bat .\config\kraft\server.properties
```

## That's it!
Kafka is now running in standalone mode without Zookeeper. You can connect to it on `localhost:9092` just like before.

---
**Note:** If you were previously running with Zookeeper, you might need to clean up your old logs or use a fresh installation, as the data structures are slightly different.
