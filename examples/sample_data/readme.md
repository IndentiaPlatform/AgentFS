# AgentFS Project

Welcome to the AgentFS project. This is a virtual knowledge file system
that provides Unix-like filesystem commands over vector databases.

## Features

- Unix-like commands: ls, cat, grep, find
- Semantic search powered by vector embeddings
- Pluggable vector store backends (Zilliz, SQLite)
- Pluggable embedding providers (OpenAI, Cohere, SiliconFlow)

## Getting Started

Install AgentFS and run `agentfs-admin init` to set up your knowledge base.
Then use `agentfs ingest <dir> <path>` to import files.
