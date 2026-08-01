name: moqcast-linux-client
arch: __ARCH__
platform: linux
version: __VERSION__
section: net
priority: optional
maintainer: MoqCast Maintainers <maintainers@example.com>
description: MoqCast native Linux publisher and viewer clients
homepage: https://github.com/yaorong97/moqcast
license: Apache-2.0
depends:
  - gstreamer1.0-tools
  - gstreamer1.0-plugins-base
  - gstreamer1.0-plugins-good
  - gstreamer1.0-plugins-bad
contents:
  - src: __STAGING__/usr/bin/moqcast-linux-watch
    dst: /usr/bin/moqcast-linux-watch
    file_info:
      mode: 0755
  - src: __STAGING__/usr/bin/moqcast-linux-publish
    dst: /usr/bin/moqcast-linux-publish
    file_info:
      mode: 0755
  - src: __STAGING__/etc/moqcast/linux/watch.toml.example
    dst: /etc/moqcast/linux/watch.toml.example
  - src: __STAGING__/etc/moqcast/linux/publish.toml.example
    dst: /etc/moqcast/linux/publish.toml.example
