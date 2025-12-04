import mongoose from "mongoose";

const requestSchema = new mongoose.Schema({
  method: String,
  url: String,
  headers: Object,
  query: Object,
  body: Object,
  rawBody: mongoose.Schema.Types.Mixed,
  protocol: {
    type: String,
    enum: ["http", "tcp"],
    default: "http",
  },
  remoteAddress: String,
  remotePort: Number,
  rawPayload: Buffer,
  asciiPayload: String,
  receivedAt: {
    type: Date,
    default: Date.now,
  },
});

export const RequestModel = mongoose.model("Request", requestSchema);