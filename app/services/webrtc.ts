import {
  SignalingConnection,
  type WsServerSdpMessage,
} from "~/services/signaling";
import { decodeBase64, encodeBase64 } from "~/utils/base64";
import { StreamController } from "~/utils/streamController";
import {
  CHUNK_SIZE,
  fileChunkSize,
  LOW_BUFFERED_AMOUNT,
  sendDelimiter,
} from "~/utils/dataChannel";
import { type OutgoingFile, sendFileList } from "~/utils/fileSender";
import { type FileWriter, ReceivedFiles } from "~/utils/receivedFiles";
import { generateNonce, validateNonce } from "~/utils/nonce";
import { decodeSdp, encodeSdp } from "~/utils/sdp";
import { generateClientTokenFromNonce } from "~/services/crypto";
import { waitICEGathering } from "~/utils/iceGathering";
import { SessionLifetime } from "~/utils/sessionLifetime";

export const protocolVersion = "2.3";

export const defaultStun = ["stun:stun.l.google.com:19302"];

export type SendFilesOptions = {
  signaling: SignalingConnection;
  stunServers: string[];
  fileDtoList: FileDto[];
  fileMap: Record<string, File>;
  targetId: string;
  signingKey: CryptoKeyPair;
  pin?: PinConfig;
  onPin: () => Promise<string | null>;
  onFilesSkip: (fileIds: string[]) => void;
  onFileProgress: (progress: FileProgress) => void;
  /** Cancels the session: closes the connection and stops every wait. */
  signal?: AbortSignal;
};

export async function sendFiles(options: SendFilesOptions) {
  const session = new SessionLifetime(options.signal);
  try {
    await sendFilesInSession(session, options);
  } finally {
    // Whichever way the session ends, close the connection, so that the peer
    // is not left waiting for us either.
    session.end(new Error("Session finished"));
  }
}

async function sendFilesInSession(
  session: SessionLifetime,
  {
    signaling,
    stunServers,
    fileDtoList,
    fileMap,
    targetId,
    signingKey,
    pin,
    onPin,
    onFilesSkip,
    onFileProgress,
  }: SendFilesOptions,
) {
  console.log("Sending to target:", targetId);
  console.log("Sending files:", fileDtoList);

  const peerConnection = await createPeerConnection(stunServers, session);

  const dataChannel = peerConnection.createDataChannel("data");
  dataChannel.binaryType = "arraybuffer";
  dataChannel.bufferedAmountLowThreshold = LOW_BUFFERED_AMOUNT;
  const dataChannelStream = createStreamController(dataChannel, session);
  const dataChannelOpened = new Promise<void>((resolve) => {
    dataChannel.onopen = () => resolve();
  });

  console.log("Creating offer...");

  const offer = await peerConnection.createOffer();
  await peerConnection.setLocalDescription(offer);
  await waitICEGathering(peerConnection);
  const localSdp = peerConnection.localDescription!.sdp;

  console.log("Local SDP: ", localSdp);

  const sessionId = Math.random().toString(36).substring(2, 15);

  signaling.send({
    type: "OFFER",
    sessionId: sessionId,
    target: targetId,
    sdp: await encodeSdp(localSdp),
  });

  console.log("Waiting for answer...");

  const answer = await session.until(
    signaling.waitForAnswer(sessionId, targetId),
  );
  const answerSdp = await decodeSdp(answer.sdp);

  console.log("Received answer SDP: ", answerSdp);

  await peerConnection.setRemoteDescription({
    type: "answer",
    sdp: answerSdp,
  });

  await session.until(dataChannelOpened);

  console.log("Data channel opened. Exchanging nonce...");

  const localNonce = await generateNonce();
  dataChannel.send(
    JSON.stringify({
      nonce: encodeBase64(localNonce),
    } as RTCNonceMessage),
  );
  const remoteNonce = await receiveNonce(dataChannelStream);
  const nonce = new Uint8Array(localNonce.length + remoteNonce.length);
  nonce.set(localNonce);
  nonce.set(remoteNonce, localNonce.length);

  console.log("Nonce exchanged. Exchanging token...");

  const localToken = await generateClientTokenFromNonce(signingKey, nonce);
  dataChannel.send(
    JSON.stringify({
      token: localToken,
    } as RTCTokenRequest),
  );

  const tokenResponseRaw = await dataChannelStream.readNext();
  if (typeof tokenResponseRaw !== "string") {
    throw new Error("Expected string");
  }
  const tokenResponse = JSON.parse(tokenResponseRaw) as RTCTokenResponse;
  if (tokenResponse.status === "INVALID_SIGNATURE") {
    console.error("Invalid signature");
    return;
  }

  let remoteToken: string;
  if (tokenResponse.status === "OK") {
    remoteToken = tokenResponse.token;
  } else if (tokenResponse.status === "PIN_REQUIRED") {
    remoteToken = tokenResponse.token;
    await handlePin<number>(
      dataChannelStream,
      dataChannel,
      onPin,
      false,
      (response) => {
        const parsed = JSON.parse(response) as RTCPinReceivingResponse;
        if (
          parsed.status === "PIN_REQUIRED" ||
          parsed.status === "TOO_MANY_ATTEMPTS"
        ) {
          return parsed.status;
        }
        return 1;
      },
    );
  } else {
    console.error("Invalid response");
    return;
  }

  console.log(`Received token: ${remoteToken}`);

  if (pin) {
    let remotePin = "";
    let pinTry = 0;

    while (true) {
      if (remotePin === pin.pin) {
        break;
      }

      if (pinTry >= pin.maxTries) {
        sendStringInChunks(
          dataChannel,
          JSON.stringify({
            status: "TOO_MANY_ATTEMPTS",
          } as RTCPinSendingResponse),
        );

        sendDelimiter(dataChannel);

        await waitBufferEmpty(dataChannel);
        return;
      }

      sendStringInChunks(
        dataChannel,
        JSON.stringify({
          status: "PIN_REQUIRED",
        } as RTCPinSendingResponse),
      );

      sendDelimiter(dataChannel);

      const remotePinRaw = await dataChannelStream.readNext();
      if (typeof remotePinRaw !== "string") {
        throw new Error("Expected string");
      }
      remotePin = (JSON.parse(remotePinRaw) as RTCPinMessage).pin;
      pinTry++;
    }
  }

  sendStringInChunks(
    dataChannel,
    JSON.stringify({
      status: "OK",
      files: fileDtoList,
    } as RTCPinSendingResponse),
  );

  sendDelimiter(dataChannel);

  console.log("Sent file list. Waiting for selection...");

  let fileListResponseRaw = await receiveStringFromChunks(dataChannelStream);
  let fileListResponse = JSON.parse(fileListResponseRaw) as RTCFileListResponse;
  let fileTokens: Record<string, string>;
  if (fileListResponse.status === "OK") {
    fileTokens = fileListResponse.files;
  } else if (fileListResponse.status === "PAIR") {
    console.log("Pairing required. Reject...");
    dataChannel.send(
      JSON.stringify({
        status: "PAIR_DECLINED",
      } as RTCPairResponse),
    );
    fileListResponseRaw = await receiveStringFromChunks(dataChannelStream);
    fileListResponse = JSON.parse(fileListResponseRaw) as RTCFileListResponse;
    if (fileListResponse.status === "OK") {
      fileTokens = fileListResponse.files;
    } else {
      return;
    }
  } else {
    return;
  }

  console.log(
    `Selected files: ${Object.keys(fileTokens).length} / ${fileDtoList.length}`,
  );

  const skippedFiles: string[] = [];
  const files: OutgoingFile[] = [];
  for (const fileDto of fileDtoList) {
    const token = fileTokens[fileDto.id];
    const file = fileMap[fileDto.id];
    if (token && file) {
      files.push({ id: fileDto.id, token, file });
    } else {
      skippedFiles.push(fileDto.id);
    }
  }

  if (skippedFiles.length > 0) {
    onFilesSkip(skippedFiles);
  }

  if (files.length === 0) {
    console.log("No files selected");
    dataChannel.close();
    peerConnection.close();
    return;
  }

  const startTime = Date.now();

  await sendFileList({
    dataChannel,
    dataChannelStream,
    files,
    chunkSize: fileChunkSize(peerConnection.sctp?.maxMessageSize),
    onFileProgress,
  });

  const sumSize = files.reduce((sum, { file }) => sum + file.size, 0);

  console.log(
    `Finished in ${Date.now() - startTime} ms. Speed: ${(sumSize * 1000) / (Date.now() - startTime) / (1024 * 1024)} MB/s`,
  );

  dataChannel.close();
  peerConnection.close();

  console.log("Connection closed");
}

export type ReceiveFilesOptions = {
  signaling: SignalingConnection;
  stunServers: string[];
  offer: WsServerSdpMessage;
  signingKey: CryptoKeyPair;
  pin?: PinConfig;
  onPin: () => Promise<string | null>;
  selectFiles: (files: FileDto[]) => Promise<string[]>;
  onFileProgress: (progress: FileProgress) => void;
  /** Cancels the session: closes the connection and stops every wait. */
  signal?: AbortSignal;
};

export async function receiveFiles(options: ReceiveFilesOptions) {
  const session = new SessionLifetime(options.signal);
  try {
    await receiveFilesInSession(session, options);
  } finally {
    // Whichever way the session ends, close the connection, so that the peer
    // is not left waiting for us either.
    session.end(new Error("Session finished"));
  }
}

async function receiveFilesInSession(
  session: SessionLifetime,
  {
    signaling,
    stunServers,
    offer,
    signingKey,
    pin,
    onPin,
    selectFiles,
    onFileProgress,
  }: ReceiveFilesOptions,
) {
  console.log("Accepting offer from:", offer.peer.id);
  const remoteSdp = await decodeSdp(offer.sdp);
  console.log("Remote SDP: ", remoteSdp);

  const peerConnection = await createPeerConnection(stunServers, session);

  const dataChannelPromise = new Promise<RTCDataChannel>((resolve) => {
    peerConnection.ondatachannel = (event) => {
      resolve(event.channel);
    };
  });

  await peerConnection.setRemoteDescription({
    type: "offer",
    sdp: remoteSdp,
  });

  console.log("Creating answer...");
  const answer = await peerConnection.createAnswer();
  await peerConnection.setLocalDescription(answer);
  await waitICEGathering(peerConnection);
  const localSdp = peerConnection.localDescription!.sdp;

  console.log("Local SDP: ", localSdp);

  signaling.send({
    type: "ANSWER",
    sessionId: offer.sessionId,
    target: offer.peer.id,
    sdp: await encodeSdp(localSdp),
  });

  console.log("Waiting for data channel...");

  const dataChannel = await session.until(dataChannelPromise);
  dataChannel.binaryType = "arraybuffer";

  console.log("Received data channel");

  const dataChannelStream = createStreamController(dataChannel, session);

  // The channel can already be open by the time it is announced.
  if (dataChannel.readyState !== "open") {
    await session.until(
      new Promise<void>((resolve) => {
        dataChannel.onopen = () => resolve();
      }),
    );
  }

  console.log("Data channel opened. Exchanging nonce...");

  const remoteNonce = await receiveNonce(dataChannelStream);
  const localNonce = await generateNonce();
  dataChannel.send(
    JSON.stringify({
      nonce: encodeBase64(localNonce),
    } as RTCNonceMessage),
  );
  const nonce = new Uint8Array(localNonce.length + remoteNonce.length);
  nonce.set(remoteNonce);
  nonce.set(localNonce, remoteNonce.length);

  const remoteTokenRaw = await dataChannelStream.readNext();
  if (typeof remoteTokenRaw !== "string") {
    throw new Error("Expected string");
  }

  const remoteToken = JSON.parse(remoteTokenRaw) as RTCTokenRequest;
  console.log(`Received token: ${remoteToken.token}`);

  const localToken = await generateClientTokenFromNonce(signingKey, nonce);
  if (pin) {
    let remotePin = "";
    let pinTry = 0;

    dataChannel.send(
      JSON.stringify({
        status: "PIN_REQUIRED",
        token: localToken,
      } as RTCTokenResponse),
    );

    while (true) {
      if (remotePin === pin.pin) {
        break;
      }

      if (pinTry >= pin.maxTries) {
        dataChannel.send(
          JSON.stringify({
            status: "TOO_MANY_ATTEMPTS",
          } as RTCPinReceivingResponse),
        );

        await waitBufferEmpty(dataChannel);
        return;
      }

      if (pinTry !== 0) {
        dataChannel.send(
          JSON.stringify({
            status: "PIN_REQUIRED",
          } as RTCPinReceivingResponse),
        );
      }

      const remotePinRaw = await dataChannelStream.readNext();
      if (typeof remotePinRaw !== "string") {
        throw new Error("Expected string");
      }
      remotePin = (JSON.parse(remotePinRaw) as RTCPinMessage).pin;
      pinTry++;
    }

    dataChannel.send(
      JSON.stringify({
        status: "OK",
      } as RTCPinReceivingResponse),
    );
  } else {
    dataChannel.send(
      JSON.stringify({
        status: "OK",
        token: localToken,
      } as RTCTokenResponse),
    );
  }

  console.log("Waiting for sender PIN status...");

  let pinSendingResponseRaw = await receiveStringFromChunks(dataChannelStream);
  let pinSendingResponse = JSON.parse(
    pinSendingResponseRaw,
  ) as RTCPinSendingResponse;
  let fileList: FileDto[];
  switch (pinSendingResponse.status) {
    case "OK":
      fileList = pinSendingResponse.files;
      break;
    case "TOO_MANY_ATTEMPTS":
      console.error("Too many attempts");
      return;
    case "PIN_REQUIRED":
      fileList = await handlePin<FileDto[]>(
        dataChannelStream,
        dataChannel,
        onPin,
        true,
        (response) => {
          const parsed = JSON.parse(response) as RTCPinSendingResponse;
          if (
            parsed.status === "PIN_REQUIRED" ||
            parsed.status === "TOO_MANY_ATTEMPTS"
          ) {
            return parsed.status;
          }
          return parsed.files;
        },
      );
      break;
  }

  console.log("Received file list:", fileList);

  const selectedFiles = new Set(await selectFiles(fileList));

  const selectedFilesMap: Record<string, FileDto> = {};
  const selectedFilesTokens: Record<string, string> = {};
  for (const file of fileList) {
    if (selectedFiles.has(file.id)) {
      selectedFilesMap[file.id] = file;
      selectedFilesTokens[file.id] = Math.random().toString();
    }
  }

  console.log(`Selected files: ${selectedFiles.size} / ${fileList.length}`);

  sendStringInChunks(
    dataChannel,
    JSON.stringify({
      status: "OK",
      files: selectedFilesTokens,
    } as RTCFileListResponse),
  );

  sendDelimiter(dataChannel);

  console.log("Receiving files...");

  const incomingFiles = new Map(
    Object.values(selectedFilesMap).map((file) => [
      file.id,
      {
        id: file.id,
        fileName: file.fileName,
        size: file.size,
        modified: file.metadata?.modified,
      },
    ]),
  );
  const receivedFiles = await ReceivedFiles.open([...incomingFiles.values()]);

  const dataChannelIterator = dataChannelStream.createAsyncIterator();
  let finished = false;
  let fileState: { id: string; writer: FileWriter; curr: number } | null = null;
  try {
    for await (const chunk of dataChannelIterator.asyncIterator) {
      if (typeof chunk === "string") {
        if (fileState) {
          const error = await fileState.writer.finish();
          if (chunk.length <= 1) {
            await receivedFiles.deliver();
          }

          onFileProgress({
            id: fileState.id,
            curr: fileState.curr,
            success: !error,
            error,
          });

          // Send status of last file
          dataChannel.send(
            JSON.stringify({
              id: fileState.id,
              success: !error,
              error,
            } as RTCSendFileResponse),
          );
        }

        if (chunk.length <= 1) {
          // Wait for the last status before closing the connection.
          await waitBufferEmpty(dataChannel);
          finished = true;
          break;
        }

        const header = JSON.parse(chunk) as RTCSendFileHeaderRequest;
        const file = incomingFiles.get(header.id);
        fileState = {
          id: header.id,
          writer:
            file && header.token === selectedFilesTokens[header.id]
              ? await receivedFiles.begin(file)
              : rejectedFile,
          curr: 0,
        };
      } else {
        if (!fileState) {
          throw new Error("Expected file state");
        }
        await fileState.writer.write(chunk);
        fileState.curr += chunk.byteLength;
        onFileProgress({
          id: fileState.id,
          curr: fileState.curr,
        });
      }
    }
  } finally {
    dataChannelIterator.releaseLock();
    receivedFiles.release();
  }

  if (!finished) {
    // The stream ended before the last file: the peer went away or the
    // session was cancelled.
    throw session.endReason ?? new Error("Connection closed before all files");
  }

  dataChannel.close();
  peerConnection.close();
}

/** Takes the data of a file that was not accepted, and reports it. */
const rejectedFile: FileWriter = {
  write: async () => {},
  finish: async () => "File was not accepted",
};

async function createPeerConnection(
  stunServers: string[],
  session: SessionLifetime,
): Promise<RTCPeerConnection> {
  const peerConnection = new RTCPeerConnection({
    iceServers:
      stunServers.length === 0
        ? undefined
        : [
            {
              urls: stunServers,
            },
          ],
  });

  peerConnection.onicecandidateerror = (event) => {
    console.error("ICE candidate error:", event);
  };

  peerConnection.oniceconnectionstatechange = () => {
    console.log(
      "ICE connection state:",
      peerConnection.iceConnectionState,
      peerConnection
        .getConfiguration()
        .iceServers?.map((server) => server.urls),
    );
  };

  // A failed connection delivers nothing more, so end the session instead of
  // waiting on it.
  peerConnection.onconnectionstatechange = () => {
    if (peerConnection.connectionState === "failed") {
      session.end(new Error("Connection failed"));
    }
  };
  session.onEnd(() => peerConnection.close());

  return peerConnection;
}

function createStreamController(
  dataChannel: RTCDataChannel,
  session: SessionLifetime,
) {
  const dataChannelStream = new StreamController<string | ArrayBuffer>();
  dataChannel.onmessage = (event) => {
    dataChannelStream.add(event.data);
  };

  // Nothing more arrives once the peer closes the channel. Ending the
  // session ends the stream, so pending reads fail instead of waiting
  // forever; what already arrived is still read first. Closing the
  // connection does not fire this event, hence the explicit close on end.
  dataChannel.addEventListener("close", () => {
    session.end(new Error("Data channel closed"));
  });
  session.onEnd(() => {
    dataChannelStream.close();
    dataChannel.close();
  });

  return dataChannelStream;
}

export type PinConfig = {
  pin: string;
  maxTries: number;
};

export type FileProgress = {
  id: string;
  curr: number;
  success?: boolean;
  error?: string;
};

export type FileDto = {
  id: string;
  fileName: string;
  size: number;
  fileType: string;
  sha256?: string;
  preview?: string;
  metadata?: FileMetadata;
};

export type FileMetadata = {
  modified?: string;
  accessed?: string;
};

type RTCNonceMessage = {
  nonce: string;
};

type RTCTokenRequest = {
  token: string;
};

type RTCTokenResponse =
  | {
      status: "OK";
      token: string;
    }
  | {
      status: "PIN_REQUIRED";
      token: string;
    }
  | {
      status: "INVALID_SIGNATURE";
    };

type RTCPinMessage = {
  pin: string;
};

type RTCPinReceivingResponse = {
  status: "OK" | "PIN_REQUIRED" | "TOO_MANY_ATTEMPTS";
};

type RTCPinSendingResponse =
  | {
      status: "OK";
      files: FileDto[];
    }
  | {
      status: "PIN_REQUIRED";
    }
  | {
      status: "TOO_MANY_ATTEMPTS";
    };

type RTCFileListResponse =
  | {
      status: "OK";
      files: Record<string, string>;
    }
  | {
      status: "PAIR";
      publicKey: string;
    }
  | {
      status: "DECLINED";
    }
  | {
      status: "INVALID_SIGNATURE";
    };

type RTCPairResponse =
  | {
      status: "OK";
      publicKey: string;
    }
  | {
      status: "PAIR_DECLINED";
    }
  | {
      status: "INVALID_SIGNATURE";
    };

type RTCSendFileHeaderRequest = {
  id: string;
  token: string;
};

type RTCSendFileResponse = {
  id: string;
  success: boolean;
  error?: string;
};

async function receiveNonce(
  dataChannelStream: StreamController<string | ArrayBuffer>,
): Promise<Uint8Array> {
  const remoteNonce = await dataChannelStream.readNext();
  if (typeof remoteNonce !== "string") {
    throw new Error("Expected string");
  }

  const nonceMsg = JSON.parse(remoteNonce) as RTCNonceMessage;
  const decodedNonce = decodeBase64(nonceMsg.nonce);

  if (!validateNonce(decodedNonce)) {
    throw new Error("Invalid remote nonce");
  }

  return decodedNonce;
}

// Note: Type <T> must be **not** a string.
async function handlePin<T>(
  dataChannelStream: StreamController<string | ArrayBuffer>,
  dataChannel: RTCDataChannel,
  onPin: () => Promise<string | null>,
  receiveInChunks: boolean,
  parseResponse: (response: string) => T | "PIN_REQUIRED" | "TOO_MANY_ATTEMPTS",
): Promise<T> {
  while (true) {
    const pin = await onPin();
    if (!pin) {
      dataChannel.close();
      throw new Error("PIN required");
    }

    dataChannel.send(
      JSON.stringify({
        pin: pin,
      } as RTCPinMessage),
    );

    let response: string;
    if (receiveInChunks) {
      response = await receiveStringFromChunks(dataChannelStream);
    } else {
      const tmp = await dataChannelStream.readNext();
      if (typeof tmp !== "string") {
        throw new Error("Expected string");
      }
      response = tmp;
    }

    const parsedResponse = parseResponse(response);
    if (parsedResponse && typeof parsedResponse !== "string") {
      return parsedResponse as T;
    }

    switch (parsedResponse) {
      case "PIN_REQUIRED":
        break;
      case "TOO_MANY_ATTEMPTS":
        throw new Error("Too many attempts");
    }
  }
}

async function receiveStringFromChunks(
  dataChannelStream: StreamController<string | ArrayBuffer>,
): Promise<string> {
  let dataChannelIterator = dataChannelStream.createAsyncIterator();
  let chunks: ArrayBuffer[] = [];
  for await (const chunk of dataChannelIterator.asyncIterator) {
    if (typeof chunk === "string") {
      break;
    }
    chunks.push(chunk);
  }
  dataChannelIterator.releaseLock();

  return arrayBufferToString(chunks);
}

function sendStringInChunks(dataChannel: RTCDataChannel, str: string) {
  const utf8Binary = new TextEncoder().encode(str);
  for (let i = 0; i < utf8Binary.length; i += CHUNK_SIZE) {
    dataChannel.send(utf8Binary.slice(i, i + CHUNK_SIZE));
  }
}

function arrayBufferToString(arrayBuffers: ArrayBuffer[]): string {
  const totalLength = arrayBuffers.reduce(
    (sum, buffer) => sum + buffer.byteLength,
    0,
  );
  const combinedArray = new Uint8Array(totalLength);
  let offset = 0;
  arrayBuffers.forEach((buffer) => {
    combinedArray.set(new Uint8Array(buffer), offset);
    offset += buffer.byteLength;
  });
  return new TextDecoder().decode(combinedArray);
}

async function waitBufferEmpty(dataChannel: RTCDataChannel) {
  // bufferedAmount does not reset when the channel closes.
  while (dataChannel.bufferedAmount > 0 && dataChannel.readyState === "open") {
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
}
