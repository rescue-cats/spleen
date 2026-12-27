//! Envoy Rate Limit Service (RLS) v3 protobuf & gRPC definitions (ADR-0008).
//!
//! Wire-compatible with `envoy.service.ratelimit.v3.RateLimitService::ShouldRateLimit`
//! including `descriptors`, `hits_addend`, and `QuotaMode` (`CHECK_AND_CONSUME`, `CHECK`, `CONSUME`).

#[allow(
    clippy::all,
    clippy::pedantic,
    missing_debug_implementations,
    unused_qualifications
)]
pub mod generated {
    pub mod envoy {
        pub mod config {
            pub mod core {
                pub mod v3 {
                    tonic::include_proto!("envoy.config.core.v3");
                }
            }
        }
        pub mod extensions {
            pub mod common {
                pub mod ratelimit {
                    pub mod v3 {
                        tonic::include_proto!("envoy.extensions.common.ratelimit.v3");
                    }
                }
            }
        }
        pub mod service {
            pub mod ratelimit {
                pub mod v3 {
                    tonic::include_proto!("envoy.service.ratelimit.v3");
                }
            }
        }
    }
}

pub use generated::envoy::config::core::v3::HeaderValue;
pub use generated::envoy::extensions::common::ratelimit::v3::{
    RateLimitDescriptor, RateLimitUnit, rate_limit_descriptor,
};
pub use generated::envoy::service::ratelimit::v3::rate_limit_response::{
    Code as ResponseCode, DescriptorStatus, RateLimit as ResponseRateLimit,
    rate_limit::Unit as ResponseUnit,
};
pub use generated::envoy::service::ratelimit::v3::rate_limit_service_client::RateLimitServiceClient;
pub use generated::envoy::service::ratelimit::v3::rate_limit_service_server::{
    RateLimitService, RateLimitServiceServer,
};
pub use generated::envoy::service::ratelimit::v3::{
    QuotaMode, RateLimitRequest, RateLimitResponse,
};
