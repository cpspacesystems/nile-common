//! Macros for logging.

#[macro_export]
macro_rules! log {
    ($severity:expr, $tag:expr, $($msg:tt)*) => {
        if let Ok(message) = $crate::log::Message::stamp_now(
            $severity,
            $tag,
            &format!($($msg)*),
        ) {
            let _ = $crate::log::target().log(&message);
        }
    };
}

#[macro_export]
macro_rules! debug {
    ($tag:expr, $($msg:tt)*) => {
        $crate::log!($crate::log::Severity::Debug, $tag, $($msg)*)
    };
}

#[macro_export]
macro_rules! info {
    ($tag:expr, $($msg:tt)*) => {
        $crate::log!($crate::log::Severity::Info, $tag, $($msg)*)
    };
}

#[macro_export]
macro_rules! warning {
    ($tag:expr, $($msg:tt)*) => {
        $crate::log!($crate::log::Severity::Warning, $tag, $($msg)*)
    };
}

#[macro_export]
macro_rules! error {
    ($tag:expr, $($msg:tt)*) => {
        $crate::log!($crate::log::Severity::Error, $tag, $($msg)*)
    };
}

#[macro_export]
macro_rules! critical {
    ($tag:expr, $($msg:tt)*) => {
        $crate::log!($crate::log::Severity::Critical, $tag, $($msg)*)
    };
}
