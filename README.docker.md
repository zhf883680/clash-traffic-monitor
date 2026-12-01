# Traffic Monitor Docker 部署

`Traffic Monitor` 是一个独立运行的 Clash / Mihomo 流量监控服务。镜像内置 Web 页面和 SQLite，不需要额外部署前端、数据库或 Node.js。

它会定时读取 Mihomo 的 `/connections`，按分钟聚合设备、主机、代理和规则维度的流量，并提供趋势、排行、二级列表和连接明细。

## 快速启动

```bash
mkdir -p data

docker run -d \
  --name traffic-monitor \
  --restart unless-stopped \
  -p 8080:8080 \
  -v "$(pwd)/data:/data" \
  zhf883680/clash-traffic-monitor:latest
```

启动后访问：

```text
http://localhost:8080/
```

首次打开页面时填写 Mihomo Controller 地址和 Secret。配置会保存到 `/data/traffic_monitor.db`，容器重启后继续使用。

## 连接 Mihomo

如果 Mihomo 运行在 Docker 宿主机上，Controller 地址通常应填写：

```text
http://host.docker.internal:9090
```

Docker Desktop 默认支持 `host.docker.internal`。Linux 使用 bridge 网络时，可以在启动命令中增加：

```bash
--add-host=host.docker.internal:host-gateway
```

也可以直接填写 Mihomo 在当前网络中可访问的宿主机或局域网 IP。不要填写容器内部的 `127.0.0.1`，除非 Mihomo 和 Traffic Monitor 位于同一个容器网络命名空间。

## Docker Compose

仓库提供了 `docker-compose.yml` 和 `.env.example`：

```bash
cp .env.example .env
docker compose up -d
```

常用环境变量：

| 变量名 | 默认值 | 说明 |
| --- | --- | --- |
| `MIHOMO_URL` | 空 | 可选的 Mihomo Controller 地址；留空时在页面首次打开后填写 |
| `MIHOMO_SECRET` | 空 | 可选的 Mihomo Bearer Token |
| `TRAFFIC_MONITOR_LISTEN` | `:8080` | 容器内监听地址 |
| `TRAFFIC_MONITOR_DB` | `/data/traffic_monitor.db` | SQLite 数据库路径 |
| `TRAFFIC_MONITOR_POLL_INTERVAL_MS` | `2000` | 读取 `/connections` 的间隔 |
| `TRAFFIC_MONITOR_RETENTION_DAYS` | `30` | 分钟级聚合数据的默认保留天数 |
| `TRAFFIC_MONITOR_ALLOWED_ORIGIN` | `*` | API 允许的跨域来源 |

如果启动时传入了 `MIHOMO_URL` 或 `MIHOMO_SECRET`，环境变量会优先于数据库中的值。后续移除环境变量但保留 `/data` 挂载时，服务会继续使用数据库中保存的配置。

## 数据持久化

必须把 `/data` 挂载到宿主机，否则升级或重建容器会丢失配置和历史统计：

```text
宿主机 ./data  ->  容器 /data
```

主要文件：

- `/data/traffic_monitor.db`：配置与 SQLite 统计数据库。
- 数据库 WAL 文件：运行时可能短暂存在，由 SQLite 自动管理。

建议将 `./data` 放在稳定磁盘上，并纳入宿主机备份。

## 升级

```bash
docker pull zhf883680/clash-traffic-monitor:latest
docker compose pull
docker compose up -d
```

也可以指定版本：

```bash
docker pull zhf883680/clash-traffic-monitor:2.6.2
```

升级时不要删除 `/data` 挂载。页面数据、Mihomo 连接配置和自动切换配置会继续保留。

## 健康检查

容器健康检查访问：

```text
http://localhost:8080/health
```

查看容器状态：

```bash
docker ps --filter name=traffic-monitor
docker logs -f traffic-monitor
```

## 页面预览

![Traffic Monitor 页面预览](https://raw.githubusercontent.com/zhf883680/clash-traffic-monitor/main/readmeImg/image.png)
