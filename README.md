# openeo-opensearch-client

> [!WARNING]
> **This repository is deprecated.** The code has moved to the `openeo-opensearch-client` module of [openeo-geotrellis-extensions](https://github.com/Open-EO/openeo-geotrellis-extensions/tree/develop/openeo-opensearch-client) ([Open-EO/openeo-geotrellis-extensions#1002](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/1002)). Please open issues and pull requests there. This repository is no longer maintained.

Simple opensearch client for openeo.

This project is imported by openeo-geotrellis-extensions. So a code change here could need a code change there too.

## Publishing to Maven Central

Releases can be published to [Maven Central](https://central.sonatype.com) through the
[Sonatype Central Portal](https://central.sonatype.org/publish/publish-portal-guide/).
This is independent of the internal Artifactory publishing done by the `Jenkinsfile`;
everything Central-specific lives in the `central` Maven profile (scaladoc jar, GPG signing, `central-publishing-maven-plugin`).

One-time setup:
1. Register/verify the `org.openeo` namespace on https://central.sonatype.com/publishing/namespaces.
2. Create a GPG key and publish its public key to a keyserver (e.g. `keys.openpgp.org`).
3. Generate a Portal user token (https://central.sonatype.com/account) and add it to `~/.m2/settings.xml`:
   ```xml
   <server>
     <id>central</id>
     <username>TOKEN_USERNAME</username>
     <password>TOKEN_PASSWORD</password>
   </server>
   ```

Publishing a release locally (Central does not accept `-SNAPSHOT` versions):
```
mvn versions:set -DnewVersion=2.1.1 -DgenerateBackupPoms=false
mvn -Pcentral -DskipTests deploy
```
The bundle is uploaded and validated; finish the release on https://central.sonatype.com/publishing/deployments
(or add `-DautoPublish=true`). Add `-DskipUpload=true` to only build the signed bundle (`target/central-publishing/central-bundle.zip`).

Publishing from GitHub: publish a GitHub release tagged `v<version>`, or run the *Publish to Maven Central* workflow manually.
It needs the repository secrets `CENTRAL_USERNAME`, `CENTRAL_PASSWORD` (Portal user token), `GPG_PRIVATE_KEY` (armored) and `GPG_PASSPHRASE`.
