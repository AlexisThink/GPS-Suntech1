import net from "net";
import mongoose from "mongoose";
import dotenv from "dotenv";
import { RequestModel } from "./models/request.model.js";
import querystring from "querystring";

// Helper para formatear y mostrar una tabla legible en consola
function formatValueForTable(v) {
  try {
    if (v === undefined || v === null) return "";
    // Buffers
    if (typeof Buffer !== "undefined" && Buffer.isBuffer(v)) {
      const hex = v.toString("hex");
      return hex.length > 200 ? hex.slice(0, 200) + "..." : hex;
    }
    // Objetos -> JSON
    if (typeof v === "object") {
      try {
        const s = JSON.stringify(v);
        return s.length > 200 ? s.slice(0, 200) + "..." : s;
      } catch (e) {
        return String(v);
      }
    }
    // Strings / números / booleanos
    return String(v);
  } catch (e) {
    return String(v);
  }
}

function printRequestTable(doc) {
  const row = {
    id: doc._id ? String(doc._id) : "",
    protocol: doc.protocol || "",
    method: doc.method || "",
    url: doc.url || "",
    remote: `${doc.remoteAddress || ""}:${doc.remotePort || ""}`,
    receivedAt: doc.receivedAt || "",
    rawBody: formatValueForTable(doc.rawBody),
    asciiPayload: formatValueForTable(doc.asciiPayload),
    rawPayloadHex: doc.rawPayload ? formatValueForTable(doc.rawPayload) : "",
    headers: doc.headers ? formatValueForTable(doc.headers) : "",
  };

  console.log("--- Nueva solicitud almacenada ---");
  console.table(row);
}

// Construir y enviar respuestas TCP configurables para mantener al dispositivo enviando datos
function getTcpResponseList(parsedResult, buf) {
  // If user provided explicit TCP_RESPONSES (JSON array), use it.
  if (process.env.TCP_RESPONSES) {
    try {
      const parsedEnv = JSON.parse(process.env.TCP_RESPONSES);
      if (Array.isArray(parsedEnv) && parsedEnv.length) return parsedEnv;
    } catch (e) {
      console.warn("Variable TCP_RESPONSES inválida, usando detección automática:", e);
    }
  }

  // Heurística para detectar si el buffer is binary-like
  function isLikelyBinary(b) {
    if (!b || b.length === 0) return false;
    // If starts with STX (0x02), likely binary framed
    if (b[0] === 0x02) return true;
    let printable = 0;
    for (let i = 0; i < b.length; i++) {
      const byte = b[i];
      if ((byte >= 32 && byte <= 126) || byte === 9 || byte === 10 || byte === 13) printable++;
    }
    return (printable / b.length) < 0.8; // if less than 80% printable -> binary
  }

  const responses = [];
  const payloadObj = parsedResult && parsedResult.parsed ? parsedResult.parsed : null;

  if (isLikelyBinary(buf)) {
    // Binary frame -> send single ACK byte
    responses.push("0x06");
  } else {
    // ASCII/text frame -> send textual OK (CRLF)
    responses.push("OK\r\n");
  }

  // If template provided and we found IMEI-like field, append formatted template
  const template = process.env.TCP_RESPONSE_TEMPLATE;
  if (template && payloadObj) {
    const imei = payloadObj.imei || payloadObj.IMEI || payloadObj.id || payloadObj.device || null;
    if (imei) {
      try {
        const formatted = template.replace(/{{\s*imei\s*}}/gi, String(imei));
        responses.push(formatted);
      } catch (e) {
        console.warn('No se pudo formatear TCP_RESPONSE_TEMPLATE:', e);
      }
    }
  }

  return responses;
}

async function sendTcpResponses(socket, parsedResult, buf) {
  const list = getTcpResponseList(parsedResult, buf);
  for (const item of list) {
    try {
      if (typeof item !== 'string') continue;
      // hex notation 0x.. -> buffer
      if (/^0x[0-9a-fA-F]+$/.test(item)) {
        const hex = item.slice(2);
        const buf = Buffer.from(hex, 'hex');
        socket.write(buf);
        console.log(`⬆️  Enviado (hex) ${hex}`);
        // small delay between writes can help some devices
        await new Promise(r => setTimeout(r, 30));
        continue;
      }

      // allow explicit 'hex:...' prefix
      if (item.startsWith('hex:')) {
        const hex = item.slice(4);
        const buf = Buffer.from(hex, 'hex');
        socket.write(buf);
        console.log(`⬆️  Enviado (hex) ${hex}`);
        await new Promise(r => setTimeout(r, 30));
        continue;
      }

      // otherwise send as UTF-8 string
      socket.write(item);
      console.log(`⬆️  Enviado (str) ${item.replace(/\r\n/g,'\\r\\n')}`);
      await new Promise(r => setTimeout(r, 30));
    } catch (e) {
      console.warn('Error enviando respuesta TCP:', e);
    }
  }
}

dotenv.config();

// 🔌 Conexión a MongoDB
const MONGO_URI = process.env.MONGO_URI || "mongodb+srv://alexisolvdeveloper_db_user:hmoBocgN1IRD1m3J@gps-test.f02daij.mongodb.net/?appName=gps-test";

mongoose
  .connect(MONGO_URI, { dbName: "gps_logs" })
  .then(() => console.log("✅ Conectado a MongoDB Atlas"))
  .catch((err) => console.error("❌ Error al conectar con MongoDB:", err));

// Nota: HTTP handling removed — server runs TCP-only. If you need HTTP keep the code above.

// -------------------------
// Servidor TCP para equipos Suntech (ST8300R)
// -------------------------
const TCP_PORT = process.env.TCP_PORT || 3000;

const tcpServer = net.createServer((socket) => {
  const remoteAddress = socket.remoteAddress;
  const remotePort = socket.remotePort;
  console.log(`🔌 Nueva conexión TCP desde ${remoteAddress}:${remotePort}`);

  socket.on("data", async (data) => {
    try {
      // data es un Buffer
      const ascii = data.toString("utf8");
      console.log(`⬇️  Datos recibidos (${remoteAddress}:${remotePort}):`, ascii);

      // Intentar parsear el payload de forma genérica
      function tryParsePayload(rawAscii, buf) {
        // 1) JSON
        try {
          const j = JSON.parse(rawAscii);
          return { parsed: j, format: "json" };
        } catch (e) {}

        // 2) querystring / key=value (& separated)
        try {
          if (rawAscii.includes("=") && (rawAscii.includes("&") || rawAscii.includes("="))) {
            const qs = querystring.parse(rawAscii);
            return { parsed: qs, format: "querystring" };
          }
        } catch (e) {}

        // 3) key:value or key=value pairs separated by comma or semicolon
        try {
          if (rawAscii.includes(",") || rawAscii.includes(";")) {
            const parts = rawAscii.split(/[,;]\s*/).filter(Boolean);
            const obj = {};
            let foundKV = false;
            for (const p of parts) {
              const sep = p.includes(":") ? ":" : p.includes("=") ? "=" : null;
              if (sep) {
                const [k, ...rest] = p.split(sep);
                const v = rest.join(sep).trim();
                obj[k.trim()] = coerceValue(v);
                foundKV = true;
              }
            }
            if (foundKV) return { parsed: obj, format: "kv_pairs" };
          }
        } catch (e) {}

        // 4) CSV-like (no keys) -> return as array of fields
        try {
          if (rawAscii.includes(",") && !rawAscii.includes("=") && !rawAscii.includes(":")) {
            const fields = rawAscii.split(/,\s*/).map(s => s.trim());
            return { parsed: { fields }, format: "csv" };
          }
        } catch (e) {}

        // 5) fallback: return raw ascii and hex
        return { parsed: { raw: rawAscii, hex: buf.toString("hex") }, format: "raw" };

        // helper to coerce numbers and booleans
        function coerceValue(v) {
          if (v === "true") return true;
          if (v === "false") return false;
          if (!isNaN(v) && v.trim() !== "") return Number(v);
          return v;
        }
      }

      const parsedResult = tryParsePayload(ascii, data);

      // Guardar en MongoDB
      const newRequest = new RequestModel({
        protocol: "tcp",
        rawPayload: data,
        asciiPayload: ascii,
        rawBody: parsedResult.parsed,
        remoteAddress,
        remotePort,
      });

      await newRequest.save();

      // Imprimir tabla legible en consola
      try { printRequestTable(newRequest); } catch (e) { console.warn('No se pudo imprimir tabla:', e); }

      // Respuestas/ACKs para que el dispositivo continúe enviando datos (configurable)
      try {
        await sendTcpResponses(socket, parsedResult, data);
      } catch (err) {
        console.warn("No se pudo enviar respuestas TCP al cliente:", err);
      }
    } catch (err) {
      console.error("Error procesando datos TCP:", err);
    }
  });

  socket.on("close", () => {
    console.log(`🔒 Conexión cerrada ${remoteAddress}:${remotePort}`);
  });

  socket.on("error", (err) => {
    console.error(`⚠️ Error en socket ${remoteAddress}:${remotePort}:`, err);
  });
});

tcpServer.listen(TCP_PORT, () => {
  console.log(`🛰️ Servidor TCP escuchando en 0.0.0.0:${TCP_PORT}`);
});