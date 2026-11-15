#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Game {
    Wizard101,
    Pirate101,
}

impl Game {
    pub fn domain(self) -> &'static str {
        match self {
            Game::Wizard101 => "wizard101.com",
            Game::Pirate101 => "pirate101.com",
        }
    }

    pub fn host(self, country: Country) -> String {
        match country {
            // US: patch.us.wizard101.com / patch.us.pirate101.com
            Country::Us => format!("patch.us.{}", self.domain()),
            // EU (Gameforge) lives on the .eu domain, not patch.eu.wizard101.com
            // (which is NXDOMAIN): patch.wizard101.eu / patch.pirate101.eu.
            Country::Eu => match self {
                Game::Wizard101 => "patch.wizard101.eu".to_string(),
                Game::Pirate101 => "patch.pirate101.eu".to_string(),
            },
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Country {
    Us,
    Eu,
}

impl Country {
    pub fn code(self) -> &'static str {
        match self {
            Country::Us => "us",
            Country::Eu => "eu",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Platform {
    Windows,
    MacOs,
    Steam,
}

impl Platform {
    pub fn port(self) -> u16 {
        match self {
            Platform::Windows => 12500,
            Platform::MacOs => 12600,
            Platform::Steam => 12700,
        }
    }
}
