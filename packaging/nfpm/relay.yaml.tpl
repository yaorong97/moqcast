name: moqcast-relay
arch: __ARCH__
platform: linux
version: __VERSION__
section: net
priority: optional
maintainer: MoqCast Maintainers <maintainers@example.com>
description: MoqCast relay node
homepage: https://gitee.com/your-org/moqcast
license: Apache-2.0
contents:
  - src: __STAGING__/usr/bin/moqcast-relay-node
    dst: /usr/bin/moqcast-relay-node
    file_info:
      mode: 0755
  - src: __STAGING__/lib/systemd/system/moqcast-relay.service
    dst: /lib/systemd/system/moqcast-relay.service
  - src: __STAGING__/etc/moqcast/relay.env.example
    dst: /etc/moqcast/relay.env.example
scripts:
  postinstall: packaging/scripts/postinstall-relay.sh
