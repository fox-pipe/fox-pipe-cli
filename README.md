# FoxPipe CLI

🔌 Command-line client for FoxPipe - secure localhost tunneling service. Expose your local services to the internet via WebSocket tunnels with real-time request statistics and automatic reconnection.

## Features

- 🚀 **Easy Setup** - Simple authentication and one-command tunnel creation
- 📊 **Live Dashboard** - Real-time statistics showing request count, active connections, and performance metrics
- 🔄 **Auto Reconnect** - Automatic reconnection with 100ms delay on connection loss
- 🔒 **Secure** - WebSocket-based architecture for secure tunneling
- ⚡ **Fast** - Parallel request handling with goroutines
- 🎯 **Cross-Platform** - Works on Linux, macOS, and Windows

## Installation

### Build from Source

You need Go 1.21 or later.

### Clone the repository
```bash
git clone https://github.com/fox-pipe/fox-pipe-cli.git
cd fox-pipe-cli
```

### Build
```bash
go mod tidy
go build -o bin/foxpipe
```

### Or install globally
```bash
go install
```

## Using Homebrew (Coming Soon)
```bash
brew install foxpipe
```

## Quick Start
Authenticate with your token:
```bash
./bin/foxpipe auth <your-token>
```

Start tunneling to your local service:
```bash
./bin/foxpipe http 8080
```

Or using the legacy format:
```bash
./bin/foxpipe 8080
```
Your service will be accessible at the public URL shown in the dashboard!

## How It Works
1. Connects to FoxPipe WebSocket endpoint: `ws://ws.foxpipe.com/ws/{token}/{tunnelId}`
2. Receives control messages for incoming requests
3. Opens separate data connections for each HTTP request
4. Forwards requests to your local service at `http://localhost:{port}`
5. Sends responses back through the tunnel

## License
This project is licensed under the MIT License.

See the [LICENSE](https://github.com/fox-pipe/fox-pipe-cli/blob/main/LICENSE) file for details.

## Links
Website: https://foxpipe.com

## Contributing
Contributions are welcome! Please feel free to submit a Pull Request.
