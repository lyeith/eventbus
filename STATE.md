# EventBus state

Canonical SSD checkout /home/spite/Projects/eventbus, main.

[v0.24.0](https://github.com/lyeith/eventbus/releases/tag/v0.24.0) is public and
latest. Source a86d91b72042ec3b61c0db893108a7dc56cda991 passed CI 47984341343.
The public darwin-arm64 download matches SHA256SUMS. v0.24.0 adds Cognito managed
login (OIDC discovery, authorization code with PKCE, token, userInfo, revoke,
logout); see docs/COGNITO.md. Temporary release resources are removed.

Local delivery coverage:
- SQS mapping Create/Get/List/Update/Delete and tags; filter-based removal,
  partial batch responses, 0–300s batching windows and batches up to 10,000.
  Exact 6 MiB admission, FIFO group bounds, original receipts and mapping/queue
  identity remain owned and joined. Provisioned polling uses fixed local workers.
- SNS admission retries for SQS/Lambda, subscription DLQ, stable IDs and FIFO
  retry order; opt-in loopback HTTP/S confirmation, delivery and effective policy.
- Lambda native async config for function/version/alias, age and retry limits,
  terminal records to local SQS/SNS/Lambda, selected compatible EventBridge, and
  S3 on failure. Owner drain joins accepted deliveries before resource teardown.

The local scope excludes AWS-managed scaling, CloudWatch, IAM/KMS and managed
signatures. HTTP/S endpoints require explicit loopback fixture selection.
EventBridge destinations use an explicitly configured compatible peer.
