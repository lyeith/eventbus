// A Cognito custom email sender: decrypt request.code with KMS, then mail it.
// The AWS Encryption SDK does the first part in a deployed handler. It is not
// a dependency here, so this reads the published message format instead:
// https://docs.aws.amazon.com/encryption-sdk/latest/developer-guide/message-format.html
import { createDecipheriv, hkdfSync } from "node:crypto";

async function kmsDecrypt(CiphertextBlob, EncryptionContext) {
  const response = await fetch(process.env.AWS_ENDPOINT_URL_KMS, {
    method: "POST",
    headers: { "Content-Type": "application/x-amz-json-1.1", "X-Amz-Target": "TrentService.Decrypt" },
    body: JSON.stringify({ KeyId: process.env.KEY_ARN, CiphertextBlob: CiphertextBlob.toString("base64"), EncryptionContext }),
  });
  if (!response.ok) throw new Error(`KMS Decrypt: ${response.status}`);
  return Buffer.from((await response.json()).Plaintext, "base64");
}

async function decrypt(message) {
  let offset = 0;
  const take = size => message.subarray(offset, offset += size);
  const sized = () => take(take(2).readUInt16BE());
  const suite = Buffer.from(take(4).subarray(2)), messageID = take(16), aad = sized();
  const context = {};
  for (let at = 2; at < aad.length;) {
    const next = () => { const size = aad.readUInt16BE(at); at += 2 + size; return aad.toString("utf8", at - size, at); };
    const key = next();
    context[key] = next();
  }
  take(2); sized(); sized();
  const dataKey = await kmsDecrypt(sized(), context);
  take(10 + 12 + 16); // frame settings, header IV and tag
  const key = Buffer.from(hkdfSync("sha256", dataKey, Buffer.alloc(0), Buffer.concat([suite, messageID]), 32));
  take(4);
  const sequence = take(4), iv = take(12), size = take(4);
  const decipher = createDecipheriv("aes-256-gcm", key, iv);
  decipher.setAAD(Buffer.concat([messageID, Buffer.from("AWSKMSEncryptionClient Final Frame"), sequence, Buffer.alloc(4), size]));
  const body = take(size.readUInt32BE());
  decipher.setAuthTag(take(16));
  return { context, code: Buffer.concat([decipher.update(body), decipher.final()]).toString("utf8") };
}

export async function handler(event) {
  const { context, code } = await decrypt(Buffer.from(event.request.code, "base64"));
  await fetch(process.env.MAILBOX_URL, { method: "POST", body: JSON.stringify({
    source: event.triggerSource, version: event.version, type: event.request.type, context, code,
    to: event.request.userAttributes.email, metadata: event.request.clientMetadata, client: event.callerContext.clientId,
  }) });
  // Like the documented example, it returns nothing.
}
