# Security policy

## Reporting a vulnerability

Report it privately: open the repository's **Security** tab and choose **Report a vulnerability**.
Please do not open a public issue.

You can expect an acknowledgement within 7 days, and a fix plan or a reasoned rejection within 30.
Fixes ship as a new version, followed by a GitHub security advisory.

## Supported versions

The latest minor release (`0.y.*` for the newest `y`) gets security fixes.

## What is protected

What the client and the server defend against, and what they leave to you, is on the
[security page](https://hupe1980.github.io/rustlineage/docs/security/).

## Verifying a release

The release workflow publishes to crates.io with trusted publishing and attests where the binary
archives and their CycloneDX bill of materials were built. From 0.3.0 on, with the GitHub CLI:

```sh
gh release download v0.3.0 --repo hupe1980/rustlineage --pattern '*.tar.gz' --pattern '*.cdx.json'
for file in rustlineage-*; do gh attestation verify "$file" --repo hupe1980/rustlineage; done
```
