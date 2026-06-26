// =============================================================================
//  Document service — S3 presigned URLs
// =============================================================================
//  Documents are large and don't belong in our API's request path. The pattern:
//
//    1. client asks our API for an upload URL
//    2. API returns a short-lived, signed S3 PUT URL (the file never touches us)
//    3. client PUTs the bytes straight to S3
//    4. client tells our API "done, here's the key" → we record a Document row
//       and enqueue the extraction task
//
//  Benefits we call out in the interview: our API handles no file bytes; S3 owns
//  upload reliability/multipart; the URL is time-limited so it can't be abused;
//  the same pattern (presigned GET) serves downloads. We also constrain
//  ContentType and embed the instance id in the key for tenant isolation/audit.
// =============================================================================

/// Port over the AWS SDK so this is testable. In production:
///   getSignedUrl(s3, new PutObjectCommand({...}), { expiresIn })
export interface S3Presigner {
  presignPut(args: {
    bucket: string;
    key: string;
    contentType: string;
    expiresInSeconds: number;
  }): Promise<string>;
  presignGet(args: {
    bucket: string;
    key: string;
    expiresInSeconds: number;
  }): Promise<string>;
}

const ALLOWED_CONTENT_TYPES = new Set([
  'application/pdf',
  'image/png',
  'image/jpeg',
]);

export class DocumentService {
  constructor(
    private readonly presigner: S3Presigner,
    private readonly bucket: string,
    private readonly newId: () => string,
  ) {}

  /// Step 1+2: hand the client a signed PUT URL. We choose the key (client never
  /// does) so a malicious client can't overwrite another applicant's documents.
  async getUploadUrl(args: {
    applicationId: string;
    filename: string;
    contentType: string;
  }): Promise<{ url: string; s3Key: string }> {
    if (!ALLOWED_CONTENT_TYPES.has(args.contentType)) {
      throw new Error(`Unsupported content type: ${args.contentType}`);
    }
    // Key embeds the application id (tenant isolation + audit) and a random uuid
    // (prevents collisions / guessing).
    const safeName = args.filename.replace(/[^\w.\-]/g, '_');
    const s3Key = `applications/${args.applicationId}/${this.newId()}-${safeName}`;

    const url = await this.presigner.presignPut({
      bucket: this.bucket,
      key: s3Key,
      contentType: args.contentType,
      expiresInSeconds: 900, // 15 min — long enough to upload, short enough to be safe
    });
    return { url, s3Key };
  }

  /// Step 4 helper: presigned GET for letting an underwriter view a document
  /// without making the bucket public.
  async getDownloadUrl(s3Key: string): Promise<string> {
    return this.presigner.presignGet({
      bucket: this.bucket,
      key: s3Key,
      expiresInSeconds: 300,
    });
  }
}
