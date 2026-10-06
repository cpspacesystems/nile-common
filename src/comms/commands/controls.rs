//! [`Command`] set available for use in NILE.
//!
//! [`Command`]: Command

use crate::comms::commands::Command;

/// Handle to a particular valve, constains are provided in this module for values of this type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct ValveHandle([u8; 2]);

pub const VALVE_OXODIZER_PRESSURE: ValveHandle = ValveHandle([b'O', b'P']);
pub const VALVE_OXODIZER_VENT: ValveHandle = ValveHandle([b'O', b'V']);
pub const VALVE_OXODIZER_RUN: ValveHandle = ValveHandle([b'O', b'R']);
pub const VALVE_OXODIZER_FILL: ValveHandle = ValveHandle([b'O', b'F']);

pub const VALVE_FUEL_PRESSURE: ValveHandle = ValveHandle([b'F', b'P']);
pub const VALVE_FUEL_VENT: ValveHandle = ValveHandle([b'F', b'V']);
pub const VALVE_FUEL_RUN: ValveHandle = ValveHandle([b'F', b'R']);

/// A "control" of the stand, an implementing type of [`Command`].
///
/// [`Command`]: Command
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Control {
    /// Safe the system, performs preset set of valve actions to reset the system to something safe.
    Safe,

    /// Open a particular valve.
    OpenValve(ValveHandle),

    /// Close a particular valve.
    CloseValve(ValveHandle),

    /// Begin a firing sequence with the given set of timings. Timing are layed out like this:
    ///
    /// ```custom
    ///                                 Oxodizer Run Valve Open
    ///                                                       |
    ///                    Fuel Run Valve Open                |
    ///                                      |                |
    /// Ignition Time                        |                |
    ///             | <----- -3000μs ------> | <-- 1500μs --> |
    /// <--------------------------------------------------------------------------------------...->
    /// ```
    ///
    /// In the timeline above we light our ignitor before opening any valves, and then open our
    /// oxodizer run valve 1.5ms after we open our fuel run valve. The timings above can be though
    /// of as being relative to opening the fuel run valve, so to ignite before opening that valve
    /// we give a negative timing.
    ///
    /// The valves will close with the same timings they opened, so in this case the fuel run valve
    /// will close 1.5ms before the oxodizer run does.
    Fire {
        /// Total burn time in microseconds. The effect of this quanity is unchanged by the given
        /// run valve offset.
        ///
        /// The quantity is exactly the time between the last run valve being opened and the first
        /// run valve being closed.
        burn_time_micros: u64,

        /// Time between the _last_ run valve opening and the ignitor being lit, i.e. ignition time
        /// minus the time the last run valve is opened. Quantity is in microseconds and negative
        /// values indicate that the ignitor is lit before the last propellant is allowed to enter
        /// the engine while positive values indicate that the ignitor is lit after both
        /// propellants' run valves have been opened.
        ignition_offset_micros: i64,

        /// Offset between the fuel and oxodizer run valve actuation times, or the time the oxodizer
        /// run valve opens minus the time the fuel run valve opens.
        ///
        /// Quantities are in microseconds and positive values indicate that the oxodizer run valve
        /// opens _after_ the fuel run valve, while negative values indicate that the oxodizer run
        /// valve opens _before_ the fuel run valve.
        ///
        /// The valves will be closed with the same offset at the end of the burn.
        propellants_offset_micros: i64,
    },
}

impl Command for Control {
    fn data(&self) -> super::CommandData {
        match self {
            Control::Safe => super::CommandData {
                command_id: super::CommandId(0),
                arg_data: vec![],
            },

            Control::OpenValve(valve_handle) => super::CommandData {
                command_id: super::CommandId(1),
                arg_data: valve_handle.0.to_vec(),
            },

            Control::CloseValve(valve_handle) => super::CommandData {
                command_id: super::CommandId(2),
                arg_data: valve_handle.0.to_vec(),
            },

            Control::Fire {
                burn_time_micros,
                ignition_offset_micros,
                propellants_offset_micros,
            } => super::CommandData {
                command_id: super::CommandId(3),
                arg_data: {
                    let mut buf = burn_time_micros.to_be_bytes().to_vec();
                    buf.append(&mut ignition_offset_micros.to_be_bytes().to_vec());
                    buf.append(&mut propellants_offset_micros.to_be_bytes().to_vec());
                    buf
                },
            },
        }
    }

    fn parse(data: super::CommandData) -> Result<Self, super::CommandParseError> {
        match data.command_id {
            // Ignoring `arg_data` is deliberate, we want to eagerly perform a system safe so
            // discarding the `Safe` command based on malformed data is counter productive.
            super::CommandId(0) => Ok(Control::Safe),

            super::CommandId(1) => Ok(Control::OpenValve(parse_valve_handle(data.arg_data)?)),
            super::CommandId(2) => Ok(Control::CloseValve(parse_valve_handle(data.arg_data)?)),

            super::CommandId(3) => {
                let expected_size = size_of::<u64>() + 2 * size_of::<i64>();

                if data.arg_data.len() != expected_size {
                    let msg = format!(
                        "Expected {} bytes but got {}.",
                        expected_size,
                        data.arg_data.len()
                    );

                    return Err(super::CommandParseError::MalformedCommandData(msg));
                }

                let burn_time_bytes = *data.arg_data[0..size_of::<u64>()]
                    .as_array()
                    .expect("Should be size of `u64`");

                let ignition_offset_bytes = *data.arg_data
                    [size_of::<u64>()..(size_of::<u64>() + size_of::<i64>())]
                    .as_array()
                    .expect("Should be size of `i64`");

                let propellants_offset_bytes = *data.arg_data
                    [(size_of::<u64>() + size_of::<i64>())..]
                    .as_array()
                    .expect("Should be size of `i64`");

                let burn_time_micros = u64::from_be_bytes(burn_time_bytes);
                let ignition_offset_micros = i64::from_be_bytes(ignition_offset_bytes);
                let propellants_offset_micros = i64::from_be_bytes(propellants_offset_bytes);

                Ok(Control::Fire {
                    burn_time_micros,
                    ignition_offset_micros,
                    propellants_offset_micros,
                })
            }

            id => Err(super::CommandParseError::UnrecognizedId(id)),
        }
    }
}

/// Parse out a [`ValveHandle`] from the given bytes and then verify that the handle is valid.
///
/// [`ValveHandle`]: ValveHandle
fn parse_valve_handle(data: Vec<u8>) -> Result<ValveHandle, super::CommandParseError> {
    if data.len() != 2 {
        let msg = format!("Expected {} bytes but got {}.", 2, data.len());
        return Err(super::CommandParseError::MalformedCommandData(msg));
    }

    let hndl = ValveHandle([data[0], data[1]]);
    verify_valve_handle(&hndl)?;
    Ok(hndl)
}

/// Produce an error if the given [`ValveHandle`] is a handle to a valve which does not exist.
///
/// [`ValveHandle`]: ValveHandle
fn verify_valve_handle(hndl: &ValveHandle) -> Result<(), super::CommandParseError> {
    if ![
        VALVE_OXODIZER_PRESSURE,
        VALVE_OXODIZER_VENT,
        VALVE_OXODIZER_RUN,
        VALVE_OXODIZER_FILL,
        VALVE_FUEL_PRESSURE,
        VALVE_FUEL_VENT,
        VALVE_FUEL_RUN,
    ]
    .contains(hndl)
    {
        let msg = "Given valve handle is invalid.".to_string();
        return Err(super::CommandParseError::MalformedCommandData(msg));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::comms::commands::{
        Command,
        controls::{Control, VALVE_FUEL_PRESSURE, VALVE_OXODIZER_FILL},
    };

    #[test]
    fn control_roundtrip_data() {
        let values = [
            Control::OpenValve(VALVE_FUEL_PRESSURE),
            Control::OpenValve(VALVE_OXODIZER_FILL),
            Control::Fire {
                burn_time_micros: 3_500_000,
                ignition_offset_micros: -5_000,
                propellants_offset_micros: 2_500,
            },
            Control::Fire {
                burn_time_micros: 2_250_000,
                ignition_offset_micros: 3_500,
                propellants_offset_micros: -65_000,
            },
        ];

        for v in values {
            assert_eq!(v, Control::parse(v.data()).unwrap());
        }
    }
}
