# One Buildpool queue in Ohio

## What changes

The existing EC2 micro instance keeps the queue available while the Mac sleeps. When a Studio slot is free, the Mac asks for work over Tailscale. EC2 gets no inbound access to the Mac.

## The evidence

- Studio currently manages both local capacity and AWS development workers.
- Almost all measured development jobs required Linux AMD64. A free ARM64 slot can only take work that targets ARM64.
- The existing CI dispatcher already runs beside the EC2 controller and handles duplicate deliveries.

## Your decisions

- Keep GitHub OIDC and SQS. The EC2 dispatcher submits locally (owner's decision).
- Use Tailscale for every cross-host Buildpool connection (owner's decision).
- **[call]** Start with locally authorized Linux jobs. Keep pull request code on isolated EC2 workers.
- **[call]** Transfer each pool only after draining its old owner and verifying recovery on the new controller.

## What it costs

- The controller becomes a single point of failure. Verify backups and measure the micro instance under load.
- Local snapshots take disk space and time. Moving dirty worktrees between machines needs separate transfer support.
- The first pull ticket upgrades the queue database. Rollback then needs a compatible controller.

## Details

[Full details](unified-ec2-controller.html)
