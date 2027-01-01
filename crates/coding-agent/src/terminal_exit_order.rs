// Exit notifications retain their arrival order while the runner is stopped.
// This also covers a case that calls process::exit before writing its timestamp.
#[cfg(any(target_os = "macos", target_os = "linux"))]
mod platform {
    use std::collections::HashMap;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

    pub(super) struct ExitOrder {
        queue: OwnedFd,
        observed: HashMap<u64, u64>,
        sequence: u64,
        next_token: u64,
        #[cfg(target_os = "linux")]
        pidfds: HashMap<u64, OwnedFd>,
    }

    impl ExitOrder {
        pub(super) fn new() -> std::io::Result<Self> {
            #[cfg(target_os = "macos")]
            let fd = unsafe { libc::kqueue() };
            #[cfg(target_os = "linux")]
            let fd = unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) };
            if fd < 0 {
                return Err(std::io::Error::last_os_error());
            }
            let queue = unsafe { OwnedFd::from_raw_fd(fd) };
            #[cfg(target_os = "macos")]
            if unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) } < 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(Self {
                queue,
                observed: HashMap::new(),
                sequence: 0,
                next_token: 0,
                #[cfg(target_os = "linux")]
                pidfds: HashMap::new(),
            })
        }

        pub(super) fn watch(&mut self, pid: u32) -> std::io::Result<u64> {
            let token = self.next_token;
            self.next_token += 1;
            #[cfg(target_os = "macos")]
            {
                let mut event: libc::kevent = unsafe { std::mem::zeroed() };
                event.ident = pid as _;
                event.filter = libc::EVFILT_PROC;
                event.flags = libc::EV_ADD | libc::EV_ONESHOT;
                event.fflags = libc::NOTE_EXIT;
                event.udata = token as usize as *mut libc::c_void;
                if unsafe {
                    libc::kevent(
                        self.queue.as_raw_fd(),
                        &event,
                        1,
                        std::ptr::null_mut(),
                        0,
                        std::ptr::null(),
                    )
                } < 0
                {
                    return Err(std::io::Error::last_os_error());
                }
            }
            #[cfg(target_os = "linux")]
            {
                let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) as libc::c_int };
                if fd < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                let pidfd = unsafe { OwnedFd::from_raw_fd(fd) };
                let mut event = libc::epoll_event {
                    events: (libc::EPOLLIN | libc::EPOLLONESHOT) as u32,
                    u64: token,
                };
                if unsafe {
                    libc::epoll_ctl(self.queue.as_raw_fd(), libc::EPOLL_CTL_ADD, fd, &mut event)
                } < 0
                {
                    return Err(std::io::Error::last_os_error());
                }
                self.pidfds.insert(token, pidfd);
            }
            Ok(token)
        }

        pub(super) fn collect(&mut self) {
            loop {
                #[cfg(target_os = "macos")]
                let mut events: [libc::kevent; 32] = unsafe { std::mem::zeroed() };
                #[cfg(target_os = "linux")]
                let mut events: [libc::epoll_event; 32] = unsafe { std::mem::zeroed() };
                #[cfg(target_os = "macos")]
                let count = {
                    let timeout = libc::timespec {
                        tv_sec: 0,
                        tv_nsec: 0,
                    };
                    unsafe {
                        libc::kevent(
                            self.queue.as_raw_fd(),
                            std::ptr::null(),
                            0,
                            events.as_mut_ptr(),
                            events.len() as _,
                            &timeout,
                        )
                    }
                };
                #[cfg(target_os = "linux")]
                let count = unsafe {
                    libc::epoll_wait(
                        self.queue.as_raw_fd(),
                        events.as_mut_ptr(),
                        events.len() as _,
                        0,
                    )
                };
                if count <= 0 {
                    break;
                }
                for event in &events[..count as usize] {
                    #[cfg(target_os = "macos")]
                    let token = event.udata as usize as u64;
                    #[cfg(target_os = "linux")]
                    let token = event.u64;
                    self.observed.entry(token).or_insert_with(|| {
                        let order = self.sequence;
                        self.sequence += 1;
                        order
                    });
                }
            }
        }

        pub(super) fn order(&self, token: u64) -> Option<u64> {
            self.observed.get(&token).copied()
        }

        pub(super) fn forget(&mut self, token: u64) {
            self.observed.remove(&token);
            #[cfg(target_os = "linux")]
            self.pidfds.remove(&token);
        }
    }
}

pub(super) struct ExitOrder {
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    inner: Option<platform::ExitOrder>,
}

impl ExitOrder {
    pub(super) fn new() -> Self {
        Self {
            #[cfg(any(target_os = "macos", target_os = "linux"))]
            inner: platform::ExitOrder::new().ok(),
        }
    }

    pub(super) fn watch(&mut self, pid: u32) -> Option<u64> {
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        return self.inner.as_mut().and_then(|inner| inner.watch(pid).ok());
        #[cfg(not(any(target_os = "macos", target_os = "linux")))]
        {
            let _ = pid;
            None
        }
    }

    pub(super) fn collect(&mut self) {
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        if let Some(inner) = &mut self.inner {
            inner.collect();
        }
    }

    pub(super) fn order(&self, token: u64) -> Option<u64> {
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        return self.inner.as_ref().and_then(|inner| inner.order(token));
        #[cfg(not(any(target_os = "macos", target_os = "linux")))]
        {
            let _ = token;
            None
        }
    }

    pub(super) fn forget(&mut self, token: u64) {
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        if let Some(inner) = &mut self.inner {
            inner.forget(token);
        }
        #[cfg(not(any(target_os = "macos", target_os = "linux")))]
        let _ = token;
    }
}
