# Agent image signing key

`cosign.pub` is the public key that verifies the signatures on Monte Carlo agent images.
The private key is an AWS KMS key (ECDSA P-256) that never leaves KMS; only the release
pipeline can sign with it.

- **Signed images:** every image a release publishes: Docker Hub `montecarlodata/agent`
  (all `<version>-<target>` tags and the `latest-*` tags that point to them) and the Lambda
  image in the `mcd-agent` ECR repositories of AWS account 590183797493, in every region.
  Releases published before this file existed are not signed.
- **Signature format:** a Cosign signature stored next to the image as the
  `sha256-<digest>.sig` tag, recorded in the public Rekor transparency log.
- **Key fingerprint** (SHA-256 of the DER public key):
  `7cbaf51a1b75017a8977558b8ce64f49b0400db226b0de2d32c6052a475c83f6`
- **Stable URL:** https://raw.githubusercontent.com/monte-carlo-data/apollo-agent/main/cosign.pub

Verify an image:

```bash
cosign verify --key cosign.pub montecarlodata/agent:<version>-<target>
```

Check the fingerprint of a downloaded key:

```bash
openssl pkey -pubin -in cosign.pub -outform DER | sha256sum
```

## Rotation

A new key is added as `cosign-<YYYY-MM-DD>.pub` next to this file; older keys stay here so
earlier releases keep verifying. Releases are never re-signed with a new key.

## Compromise

If the key is suspected compromised, Monte Carlo disables it in KMS, creates a new key, and
publishes the new public key and fingerprint here. Customers are notified with the last
release that the old key is valid for; signatures made with it after that release must not
be trusted.

## Contact

Report a security issue to security@montecarlodata.com (see [SECURITY.md](SECURITY.md)).
