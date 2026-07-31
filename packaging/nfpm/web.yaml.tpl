name: moqcast-web
arch: __ARCH__
platform: linux
version: __VERSION__
section: web
priority: optional
maintainer: MoqCast Maintainers <maintainers@example.com>
description: MoqCast web frontend assets
homepage: https://gitee.com/your-org/moqcast
license: Apache-2.0
contents:
  - src: __STAGING__/usr/share/moqcast/web
    dst: /usr/share/moqcast/web
    type: tree
  - src: __STAGING__/usr/lib/moqcast/render-web-env.sh
    dst: /usr/lib/moqcast/render-web-env.sh
    file_info:
      mode: 0755
  - src: __STAGING__/etc/moqcast/web.env.example
    dst: /etc/moqcast/web.env.example
  - src: __STAGING__/etc/caddy/conf.d/moqcast.Caddyfile.example
    dst: /etc/caddy/conf.d/moqcast.Caddyfile.example
scripts:
  postinstall: packaging/scripts/postinstall-web.sh
