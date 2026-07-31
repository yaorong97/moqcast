name: moqcast-signaling
arch: __ARCH__
platform: linux
version: __VERSION__
section: net
priority: optional
maintainer: MoqCast Maintainers <maintainers@example.com>
description: MoqCast signaling server
homepage: https://gitee.com/your-org/moqcast
license: Apache-2.0
contents:
  - src: __STAGING__/usr/bin/moqcast-signaling-server
    dst: /usr/bin/moqcast-signaling-server
    file_info:
      mode: 0755
  - src: __STAGING__/lib/systemd/system/moqcast-signaling.service
    dst: /lib/systemd/system/moqcast-signaling.service
  - src: __STAGING__/etc/moqcast/signaling.env.example
    dst: /etc/moqcast/signaling.env.example
scripts:
  postinstall: packaging/scripts/postinstall-signaling.sh
