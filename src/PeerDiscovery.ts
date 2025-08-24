/**
 * @fileoverview Higher-level P2P peer discovery system for Bun runtime
 * @author Your Name
 * @version 1.0.0
 */

import { EventEmitter } from "events";
import { createHash } from "crypto";

/**
 * Represents a peer in the P2P network
 */
export interface Peer {
  /** Unique identifier for the peer */
  id: string;
  /** Network address (IP:port or multiaddr) */
  address: string;
  /** Last time this peer was seen */
  lastSeen: Date;
  /** Peer metadata */
  metadata?: Record<string, any>;
  /** Connection status */
  status: 'connected' | 'disconnected' | 'connecting';
  /** Protocol version supported by peer */
  protocolVersion?: string;
}

/**
 * Configuration options for peer discovery
 */
export interface PeerDiscoveryConfig {
  /** Local peer ID */
  peerId: string;
  /** Port to listen on for discovery */
  port?: number;
  /** Discovery interval in milliseconds */
  discoveryInterval?: number;
  /** Maximum number of peers to maintain */
  maxPeers?: number;
  /** Timeout for peer responses in milliseconds */
  timeout?: number;
  /** Enable multicast DNS discovery */
  enableMDNS?: boolean;
  /** Enable DHT-based discovery */
  enableDHT?: boolean;
  /** Bootstrap peers for initial connection */
  bootstrapPeers?: string[];
  /** Custom discovery protocols */
  customProtocols?: DiscoveryProtocol[];
}

/**
 * Interface for custom discovery protocols
 */
export interface DiscoveryProtocol {
  /** Protocol name */
  name: string;
  /** Start the discovery protocol */
  start(): Promise<void>;
  /** Stop the discovery protocol */
  stop(): Promise<void>;
  /** Discover peers using this protocol */
  discover(): Promise<Peer[]>;
}

/**
 * Events emitted by PeerDiscovery
 */
export interface PeerDiscoveryEvents {
  /** Emitted when a new peer is discovered */
  'peer:discovered': (peer: Peer) => void;
  /** Emitted when a peer disconnects */
  'peer:disconnected': (peerId: string) => void;
  /** Emitted when peer list is updated */
  'peers:updated': (peers: Peer[]) => void;
  /** Emitted on discovery errors */
  'error': (error: Error) => void;
  /** Emitted when discovery starts */
  'discovery:started': () => void;
  /** Emitted when discovery stops */
  'discovery:stopped': () => void;
}

/**
 * Higher-level P2P peer discovery class that abstracts various discovery mechanisms
 * 
 * @example
 * ```typescript
 * const discovery = new PeerDiscovery({
 *   peerId: 'my-peer-id',
 *   port: 8080,
 *   enableMDNS: true,
 *   bootstrapPeers: ['127.0.0.1:8081']
 * });
 * 
 * discovery.on('peer:discovered', (peer) => {
 *   console.log('New peer discovered:', peer.id);
 * });
 * 
 * await discovery.start();
 * ```
 */
export class PeerDiscovery extends EventEmitter {
  private readonly config: Required<PeerDiscoveryConfig>;
  private readonly peers: Map<string, Peer> = new Map();
  private readonly protocols: Map<string, DiscoveryProtocol> = new Map();
  private discoveryTimer?: Timer;
  private isRunning = false;
  private server?: any; // Bun server instance

  /**
   * Creates a new PeerDiscovery instance
   * 
   * @param config - Configuration options for peer discovery
   */
  constructor(config: PeerDiscoveryConfig) {
    super();
    
    // Set default configuration
    this.config = {
      peerId: config.peerId,
      port: config.port ?? 8080,
      discoveryInterval: config.discoveryInterval ?? 30000, // 30 seconds
      maxPeers: config.maxPeers ?? 50,
      timeout: config.timeout ?? 5000,
      enableMDNS: config.enableMDNS ?? true,
      enableDHT: config.enableDHT ?? false,
      bootstrapPeers: config.bootstrapPeers ?? [],
      customProtocols: config.customProtocols ?? []
    };

    this.setupProtocols();
  }

  /**
   * Get the current peer ID
   */
  public get peerId(): string {
    return this.config.peerId;
  }

  /**
   * Get all discovered peers
   */
  public get allPeers(): ReadonlyArray<Peer> {
    return Array.from(this.peers.values());
  }

  /**
   * Get connected peers only
   */
  public get connectedPeers(): ReadonlyArray<Peer> {
    return this.allPeers.filter(peer => peer.status === 'connected');
  }

  /**
   * Get number of discovered peers
   */
  public get peerCount(): number {
    return this.peers.size;
  }

  /**
   * Check if discovery is currently running
   */
  public get running(): boolean {
    return this.isRunning;
  }

  /**
   * Start peer discovery
   * 
   * @throws {Error} If discovery is already running
   */
  public async start(): Promise<void> {
    if (this.isRunning) {
      throw new Error('Peer discovery is already running');
    }

    try {
      // Start HTTP server for peer communication
      this.server = Bun.serve({
        port: this.config.port,
        fetch: this.handleRequest.bind(this)
      });

      // Initialize discovery protocols
      for (const protocol of this.protocols.values()) {
        await protocol.start();
      }

      // Connect to bootstrap peers
      await this.connectBootstrapPeers();

      // Start periodic discovery
      this.startDiscoveryLoop();

      this.isRunning = true;
      this.emit('discovery:started');
      
    } catch (error) {
      this.emit('error', error as Error);
      throw error;
    }
  }

  /**
   * Stop peer discovery
   */
  public async stop(): Promise<void> {
    if (!this.isRunning) {
      return;
    }

    try {
      // Stop discovery timer
      if (this.discoveryTimer) {
        clearInterval(this.discoveryTimer);
        this.discoveryTimer = undefined;
      }

      // Stop all protocols
      for (const protocol of this.protocols.values()) {
        await protocol.stop();
      }

      // Close server
      if (this.server) {
        this.server.stop();
        this.server = undefined;
      }

      this.isRunning = false;
      this.emit('discovery:stopped');
      
    } catch (error) {
      this.emit('error', error as Error);
    }
  }

  /**
   * Manually add a peer to the discovery list
   * 
   * @param address - Peer address (IP:port)
   * @param metadata - Optional peer metadata
   */
  public async addPeer(address: string, metadata?: Record<string, any>): Promise<Peer | null> {
    try {
      const peerId = this.generatePeerId(address);
      
      if (this.peers.has(peerId)) {
        return this.peers.get(peerId)!;
      }

      const peer: Peer = {
        id: peerId,
        address,
        lastSeen: new Date(),
        metadata,
        status: 'disconnected'
      };

      // Attempt to connect and verify peer
      const isReachable = await this.verifyPeer(peer);
      if (isReachable) {
        peer.status = 'connected';
        this.peers.set(peerId, peer);
        this.emit('peer:discovered', peer);
        this.emit('peers:updated', this.allPeers);
        return peer;
      }

      return null;
    } catch (error) {
      this.emit('error', error as Error);
      return null;
    }
  }

  /**
   * Remove a peer from the discovery list
   * 
   * @param peerId - ID of peer to remove
   */
  public removePeer(peerId: string): boolean {
    if (this.peers.has(peerId)) {
      this.peers.delete(peerId);
      this.emit('peer:disconnected', peerId);
      this.emit('peers:updated', this.allPeers);
      return true;
    }
    return false;
  }

  /**
   * Get a specific peer by ID
   * 
   * @param peerId - Peer ID to lookup
   */
  public getPeer(peerId: string): Peer | undefined {
    return this.peers.get(peerId);
  }

  /**
   * Refresh peer information and connectivity
   */
  public async refreshPeers(): Promise<void> {
    const refreshPromises = Array.from(this.peers.values()).map(async (peer) => {
      const isReachable = await this.verifyPeer(peer);
      peer.status = isReachable ? 'connected' : 'disconnected';
      peer.lastSeen = new Date();
    });

    await Promise.allSettled(refreshPromises);
    this.emit('peers:updated', this.allPeers);
  }

  /**
   * Add a custom discovery protocol
   * 
   * @param protocol - Custom discovery protocol implementation
   */
  public addProtocol(protocol: DiscoveryProtocol): void {
    this.protocols.set(protocol.name, protocol);
  }

  /**
   * Remove a discovery protocol
   * 
   * @param protocolName - Name of protocol to remove
   */
  public removeProtocol(protocolName: string): boolean {
    return this.protocols.delete(protocolName);
  }

  /**
   * Setup built-in discovery protocols
   * @private
   */
  private setupProtocols(): void {
    // Add custom protocols from config
    this.config.customProtocols.forEach(protocol => {
      this.protocols.set(protocol.name, protocol);
    });

    // TODO: Add built-in MDNS and DHT protocols when available
    if (this.config.enableMDNS) {
      // this.protocols.set('mdns', new MDNSProtocol(this.config));
    }

    if (this.config.enableDHT) {
      // this.protocols.set('dht', new DHTProtocol(this.config));
    }
  }

  /**
   * Start the discovery loop
   * @private
   */
  private startDiscoveryLoop(): void {
    this.discoveryTimer = setInterval(async () => {
      await this.runDiscovery();
    }, this.config.discoveryInterval);

    // Run initial discovery
    setImmediate(() => this.runDiscovery());
  }

  /**
   * Run peer discovery across all protocols
   * @private
   */
  private async runDiscovery(): Promise<void> {
    try {
      const discoveryPromises = Array.from(this.protocols.values()).map(async (protocol) => {
        try {
          return await protocol.discover();
        } catch (error) {
          this.emit('error', new Error(`Discovery failed for protocol ${protocol.name}: ${error}`));
          return [];
        }
      });

      const results = await Promise.allSettled(discoveryPromises);
      const discoveredPeers = results
        .filter(result => result.status === 'fulfilled')
        .flatMap(result => (result as PromiseFulfilledResult<Peer[]>).value);

      // Process discovered peers
      for (const peer of discoveredPeers) {
        if (!this.peers.has(peer.id) && this.peers.size < this.config.maxPeers) {
          this.peers.set(peer.id, peer);
          this.emit('peer:discovered', peer);
        } else if (this.peers.has(peer.id)) {
          // Update existing peer
          const existingPeer = this.peers.get(peer.id)!;
          existingPeer.lastSeen = peer.lastSeen;
          existingPeer.status = peer.status;
        }
      }

      if (discoveredPeers.length > 0) {
        this.emit('peers:updated', this.allPeers);
      }
    } catch (error) {
      this.emit('error', error as Error);
    }
  }

  /**
   * Connect to bootstrap peers
   * @private
   */
  private async connectBootstrapPeers(): Promise<void> {
    const connectionPromises = this.config.bootstrapPeers.map(address => 
      this.addPeer(address, { bootstrap: true })
    );

    await Promise.allSettled(connectionPromises);
  }

  /**
   * Generate a peer ID from address
   * @private
   */
  private generatePeerId(address: string): string {
    return createHash('sha256').update(address).digest('hex').substring(0, 16);
  }

  /**
   * Verify if a peer is reachable
   * @private
   */
  private async verifyPeer(peer: Peer): Promise<boolean> {
    try {
      const [host, port] = peer.address.split(':');
      const url = `http://${host}:${port}/ping`;
      
      const response = await fetch(url, {
        method: 'GET',
        signal: AbortSignal.timeout(this.config.timeout)
      });

      return response.ok;
    } catch {
      return false;
    }
  }

  /**
   * Handle incoming HTTP requests
   * @private
   */
  private async handleRequest(request: Request): Promise<Response> {
    const url = new URL(request.url);
    
    switch (url.pathname) {
      case '/ping':
        return new Response(JSON.stringify({ 
          peerId: this.config.peerId,
          status: 'ok',
          timestamp: Date.now()
        }), {
          headers: { 'Content-Type': 'application/json' }
        });
        
      case '/peers':
        return new Response(JSON.stringify({
          peers: this.allPeers.map(p => ({
            id: p.id,
            address: p.address,
            lastSeen: p.lastSeen.toISOString()
          }))
        }), {
          headers: { 'Content-Type': 'application/json' }
        });
        
      default:
        return new Response('Not Found', { status: 404 });
    }
  }
}
