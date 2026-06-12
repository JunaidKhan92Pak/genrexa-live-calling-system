require("dotenv").config();
const express = require("express");
const { createServer } = require("http");
const { Server } = require("socket.io");
const mongoose = require("mongoose");
const jwt = require("jsonwebtoken");

// ── MongoDB ───────────────────────────────────────────────────────────────────

mongoose
  .connect(process.env.MONGODB_URI)
  .then(() => console.log("[socket] MongoDB connected"))
  .catch((err) => console.error("[socket] MongoDB error:", err));

const callRequestSchema = new mongoose.Schema(
  {
    projectId:   { type: mongoose.Schema.Types.ObjectId, ref: "Project", default: null },
    clientId:    { type: mongoose.Schema.Types.ObjectId, ref: "User", required: true },
    adminId:     { type: mongoose.Schema.Types.ObjectId, ref: "Admin", default: null },
    initiatedBy: { type: String, enum: ["CLIENT", "ADMIN"], required: true },
    status:      { type: String, enum: ["PENDING", "ACTIVE", "ENDED", "DECLINED"], default: "PENDING" },
    startedAt:   { type: Date, default: null },
    endedAt:     { type: Date, default: null },
  },
  { timestamps: true }
);

const CallRequest = mongoose.model("CallRequest", callRequestSchema);

// ── HTTP + Socket.IO ──────────────────────────────────────────────────────────

const app = express();
const httpServer = createServer(app);

// Explicit origins from env (production use)
const allowedOrigins = (process.env.CLIENT_URL || "")
  .split(",")
  .map((o) => o.trim())
  .filter(Boolean);

const io = new Server(httpServer, {
  cors: {
    origin: (origin, cb) => {
      if (!origin) return cb(null, true); // server-to-server / curl
      if (allowedOrigins.includes(origin)) return cb(null, true); // explicit list
      // In dev: allow any origin on port 3000 (handles changing LAN IPs)
      if (process.env.NODE_ENV !== "production" && /^https?:\/\/[^/]+:3000$/.test(origin)) {
        return cb(null, true);
      }
      cb(new Error(`CORS blocked: ${origin}`));
    },
    methods: ["GET", "POST"],
    credentials: true,
  },
});

app.get("/health", (_req, res) => res.json({ status: "ok", timestamp: new Date().toISOString() }));

// ── Auth middleware ───────────────────────────────────────────────────────────

io.use((socket, next) => {
  const token = socket.handshake.auth?.token;
  if (!token) return next(new Error("AUTH_REQUIRED"));
  try {
    const decoded = jwt.verify(token, process.env.JWT_SECRET);
    socket.userId = decoded.userId;
    socket.role   = decoded.role;
    socket.name   = decoded.name;
    next();
  } catch {
    next(new Error("AUTH_INVALID"));
  }
});

// ── Connected users registry ──────────────────────────────────────────────────
// userId → { socketId, role, name }
const connectedUsers = new Map();
let adminSocketId = null;

// ── Connection handler ────────────────────────────────────────────────────────

io.on("connection", (socket) => {
  connectedUsers.set(socket.userId, { socketId: socket.id, role: socket.role, name: socket.name });

  if (socket.role === "ADMIN") {
    adminSocketId = socket.id;
    // Send all currently online client userIds
    const onlineClients = [];
    for (const [uid, info] of connectedUsers.entries()) {
      if (info.role === "CLIENT") onlineClients.push(uid);
    }
    socket.emit("users:online", { userIds: onlineClients });
  } else if (socket.role === "CLIENT") {
    // Notify admin this client came online
    if (adminSocketId) {
      io.to(adminSocketId).emit("user:online", { userId: socket.userId });
    }
  }

  console.log(`[+] ${socket.role} ${socket.name} (${socket.userId}) connected`);

  socket.on("disconnect", async () => {
    connectedUsers.delete(socket.userId);
    if (socket.role === "ADMIN" && adminSocketId === socket.id) {
      adminSocketId = null;
    } else if (socket.role === "CLIENT") {
      if (adminSocketId) {
        io.to(adminSocketId).emit("user:offline", { userId: socket.userId });
      }
    }
    console.log(`[-] ${socket.role} ${socket.name} disconnected`);

    // End any active call or decline any pending call involving this user
    try {
      const userObjectId = mongoose.Types.ObjectId.isValid(socket.userId)
        ? new mongoose.Types.ObjectId(socket.userId)
        : null;
      if (!userObjectId) return;

      // Admin is a singleton — match any call; client matches by clientId
      const callQuery = socket.role === "ADMIN"
        ? { status: { $in: ["ACTIVE", "PENDING"] } }
        : { clientId: userObjectId, status: { $in: ["ACTIVE", "PENDING"] } };

      const calls = await CallRequest.find(callQuery);

      for (const call of calls) {
        const callId = call._id.toString();

        if (call.status === "ACTIVE") {
          await CallRequest.findByIdAndUpdate(call._id, { status: "ENDED", endedAt: new Date() });
          const roomId = `call:${callId}`;
          io.to(roomId).emit("call:ended", { callId });
          const roomSockets = await io.in(roomId).fetchSockets();
          for (const s of roomSockets) s.leave(roomId);

        } else if (call.status === "PENDING") {
          await CallRequest.findByIdAndUpdate(call._id, { status: "DECLINED" });
          if (socket.role === "CLIENT" && adminSocketId) {
            // Client disconnected — remove their pending request from admin's panel
            io.to(adminSocketId).emit("call:pending-cancelled", { callId });
          } else if (socket.role === "ADMIN") {
            // Admin disconnected while client was ringing (ADMIN-initiated call)
            const clientInfo = connectedUsers.get(call.clientId?.toString());
            if (clientInfo) io.to(clientInfo.socketId).emit("call:declined", { callId });
          }
        }
      }
    } catch (err) {
      console.error("[socket] disconnect call cleanup error", err);
    }
  });

  // ── call:request ─────────────────────────────────────────────────────────
  // CLIENT → silent call request notification to admin (no ringing)
  // ADMIN  → actual incoming call to the specific client (rings on client side)
  // Payload: { callId, projectId }
  socket.on("call:request", async ({ callId, projectId }) => {
    try {
      const call = await CallRequest.findById(callId);
      if (!call) return;

      if (socket.role === "CLIENT") {
        // Client cannot directly call admin — send a silent pending notification only
        if (adminSocketId) {
          io.to(adminSocketId).emit("call:pending", {
            callId,
            projectId,
            clientName: socket.name,
            clientId: socket.userId,
          });
        }
      } else if (socket.role === "ADMIN") {
        const clientInfo = connectedUsers.get(call.clientId.toString());
        if (!clientInfo) {
          // Client is offline — notify admin immediately so they don't wait forever
          await CallRequest.findByIdAndUpdate(callId, { status: "DECLINED" });
          socket.emit("call:declined", { callId, reason: "offline" });
          return;
        }
        // Admin initiates a real call — always display "Genrexa" as the caller identity
        io.to(clientInfo.socketId).emit("call:incoming", {
          callId,
          projectId,
          callerName: "Genrexa",
          callerRole: "ADMIN",
          callerId: socket.userId,
        });
      }
    } catch (err) {
      console.error("[socket] call:request error", err);
    }
  });

  // ── call:request-accept ──────────────────────────────────────────────────
  // Admin acknowledges a client's call request — notifies client but does NOT start a call
  socket.on("call:request-accept", async ({ callId }) => {
    if (socket.role !== "ADMIN") return;
    try {
      const call = await CallRequest.findById(callId);
      if (!call) return;
      const clientInfo = connectedUsers.get(call.clientId.toString());
      if (clientInfo) {
        io.to(clientInfo.socketId).emit("call:request-acknowledged", { callId });
      }
    } catch (err) {
      console.error("[socket] call:request-accept error", err);
    }
  });

  // ── call:accept ──────────────────────────────────────────────────────────
  socket.on("call:accept", async ({ callId }) => {
    try {
      const call = await CallRequest.findByIdAndUpdate(
        callId,
        {
          status: "ACTIVE",
          startedAt: new Date(),
          ...(socket.role === "ADMIN" ? { adminId: socket.userId } : {}),
        },
        { new: true }
      );
      if (!call) return;

      const roomId = `call:${callId}`;
      socket.join(roomId);

      // Notify the requester to join
      if (socket.role === "ADMIN") {
        const clientInfo = connectedUsers.get(call.clientId.toString());
        if (clientInfo) io.to(clientInfo.socketId).emit("call:accepted", { callId, roomId });
      } else {
        if (adminSocketId) io.to(adminSocketId).emit("call:accepted", { callId, roomId });
      }

      // Confirm to the accepter
      socket.emit("call:accepted", { callId, roomId });
    } catch (err) {
      console.error("[socket] call:accept error", err);
    }
  });

  // ── call:join ────────────────────────────────────────────────────────────
  socket.on("call:join", ({ callId }) => {
    const roomId = `call:${callId}`;
    socket.join(roomId);
    // Signal admin to create WebRTC offer (admin is always offerer)
    if (adminSocketId) {
      io.to(adminSocketId).emit("call:ready", { callId });
    }
  });

  // ── call:decline ─────────────────────────────────────────────────────────
  socket.on("call:decline", async ({ callId }) => {
    try {
      const call = await CallRequest.findByIdAndUpdate(
        callId,
        { status: "DECLINED" },
        { new: true }
      );
      if (!call) return;

      if (socket.role === "ADMIN") {
        const clientInfo = connectedUsers.get(call.clientId.toString());
        if (clientInfo) io.to(clientInfo.socketId).emit("call:declined", { callId });
      } else {
        if (adminSocketId) io.to(adminSocketId).emit("call:declined", { callId });
      }
    } catch (err) {
      console.error("[socket] call:decline error", err);
    }
  });

  // ── call:end ─────────────────────────────────────────────────────────────
  socket.on("call:end", async ({ callId }) => {
    try {
      await CallRequest.findByIdAndUpdate(callId, {
        status: "ENDED",
        endedAt: new Date(),
      });
      const roomId = `call:${callId}`;
      io.to(roomId).emit("call:ended", { callId });
      const sockets = await io.in(roomId).fetchSockets();
      for (const s of sockets) s.leave(roomId);
    } catch (err) {
      console.error("[socket] call:end error", err);
    }
  });

  // ── WebRTC signaling relay ────────────────────────────────────────────────

  socket.on("rtc:offer", ({ callId, offer }) => {
    socket.to(`call:${callId}`).emit("rtc:offer", { callId, offer });
  });

  socket.on("rtc:answer", ({ callId, answer }) => {
    socket.to(`call:${callId}`).emit("rtc:answer", { callId, answer });
  });

  socket.on("rtc:ice-candidate", ({ callId, candidate }) => {
    socket.to(`call:${callId}`).emit("rtc:ice-candidate", { callId, candidate });
  });

  // ── Camera toggle notification ────────────────────────────────────────────
  // Relay to the other party so they switch between avatar view and video view
  socket.on("call:camera-toggle", ({ callId, enabled }) => {
    socket.to(`call:${callId}`).emit("call:camera-toggle", { callId, enabled });
  });

  // ── Screen share toggle notification ─────────────────────────────────────
  // Relay so the remote party can show the "Screen Sharing" label
  socket.on("call:screenshare-toggle", ({ callId, enabled }) => {
    socket.to(`call:${callId}`).emit("call:screenshare-toggle", { callId, enabled });
  });

  // ── In-call chat ──────────────────────────────────────────────────────────
  socket.on("call:chat-message", ({ callId, text }) => {
    io.to(`call:${callId}`).emit("call:chat-message", {
      callId,
      text,
      senderName: socket.name,
      senderRole: socket.role,
      timestamp: new Date().toISOString(),
    });
  });
});

// ── Start ─────────────────────────────────────────────────────────────────────

const PORT = parseInt(process.env.PORT || "3001", 10);
httpServer.listen(PORT, () => {
  console.log(`[socket] Server running on http://localhost:${PORT}`);
});
