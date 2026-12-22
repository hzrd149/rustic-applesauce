// Fictional profiles. The browser resolves media.example to bundled artwork.
pub const PEOPLE: &[(&str, &str, &str)] = &[
  (
    "Alex Rivera",
    "Making a small corner of the web feel like home.",
    "https://media.example/0",
  ),
  (
    "Maya Chen",
    "Alpine mornings, analog cameras. Based in Canmore.",
    "https://media.example/1",
  ),
  (
    "Theo Park",
    "I build small tools for the open web. Currently running a Nostr relay.",
    "https://media.example/2",
  ),
  (
    "Amara Wells",
    "Printmaker and collector of odd little books.",
    "https://media.example/3",
  ),
  (
    "Yuki Mori",
    "Architecture, light, and the space in between.",
    "https://media.example/4",
  ),
  (
    "Jon Bell",
    "Bikepacking, broken cameras and the occasional field recording.",
    "https://media.example/5",
  ),
  (
    "Clara Hart",
    "Coastal walks and ceramics. New to Nostr.",
    "https://media.example/6",
  ),
  (
    "Miles Cole",
    "Jazz records, shortwave radio and open source.",
    "https://media.example/7",
  ),
  (
    "Luca Meyer",
    "Designer and weekend sailor.",
    "https://media.example/8",
  ),
  (
    "Priya Shah",
    "Public libraries and community networks.",
    "https://media.example/9",
  ),
  (
    "Sam North",
    "Retired ranger. Always have a spare map.",
    "https://media.example/10",
  ),
  (
    "Inés Costa",
    "I write about food and the cities I call home.",
    "https://media.example/11",
  ),
  (
    "Nico Reyes",
    "Learning to grow things on a very small balcony.",
    "https://media.example/12",
  ),
];

// Author, age in seconds at startup, kind-1 content. The first day is loaded initially.
pub const POSTS: &[(usize, u64, &str)] = &[
  (
    1,
    180,
    "First light on the lake. For about two minutes the whole ridge was on fire.\n\nhttps://media.example/lake.webp",
  ),
  (
    2,
    720,
    "Took one relay offline for maintenance this morning. My notes still made it through the other one.\n\nThat’s my favorite thing about the outbox model. #nostr",
  ),
  (
    3,
    1440,
    "One last print before I call it a day. Still can’t decide which blue I like better.\n\nhttps://media.example/studio.webp",
  ),
  (
    12,
    2340,
    "Six tomatoes from a windowsill the size of a postcard. I’m counting that as a harvest.",
  ),
  (
    10,
    3000,
    "Head up the west side. The footbridge is back in and the switchbacks are clear.",
  ),
  (
    5,
    3960,
    "Anyone done the ridge loop since the storm? Trying to figure out which way to take the bikes.",
  ),
  (
    7,
    6200,
    "Today’s find at the record shop was a handwritten review tucked inside the sleeve. Dated 1974. I think I like it as much as the album.",
  ),
  (
    9,
    9800,
    "We had twelve people at the library’s first repair night. We fixed a kettle and three bikes, and someone taught me how to solder.",
  ),
  (
    8,
    15120,
    "Count me in. I can bring a folding table and some spare clips.",
  ),
  (
    6,
    18500,
    "Saturday morning clay swap by the harbor. Bring a mug you made, leave with one you didn’t.",
  ),
  (
    4,
    26000,
    "I keep a folder of photos of the same staircase at different times of day. It’s quietly becoming my favorite project. #architecture",
  ),
  (
    11,
    41600,
    "A recipe worth keeping. Toast yesterday’s bread, rub it with garlic, then grate a tomato straight onto it. Salt and good olive oil.",
  ),
  (
    1,
    68000,
    "Charging the batteries, packing the tripod. Alarm set for 4:15.",
  ),
  (
    2,
    92000,
    "I put a tiny screen on my desk that shows the latest note from my friends. No scrolling, just one sentence at a time.",
  ),
  (
    3,
    114000,
    "An unexpected side effect of screen printing is having a very strong opinion about drying racks.",
  ),
  (
    9,
    166000,
    "The community mesh made it to the old station. There’s now a place to sit and get online for free at both ends of the line.",
  ),
  (12, 249600, "The basil has officially taken over."),
  (
    6,
    330000,
    "The rain finally stopped long enough to take the long way home.",
  ),
  (
    4,
    394000,
    "The best room in the museum is the landing halfway up the stairs.",
  ),
  (
    7,
    488000,
    "Set up a little listening station downstairs. Tonight we start with Blue Train.",
  ),
  (
    5,
    541000,
    "A week away with a bike, one change of clothes and a borrowed tent. Highly recommended.",
  ),
];

pub const LIVE: &[(usize, &str)] = &[
  (
    1,
    "Back at the trailhead. The canoe was already out there when I arrived. #photography",
  ),
  (
    7,
    "Listening to the rain come through on the studio mics. I’m keeping that take.",
  ),
  (
    9,
    "The last two seats for repair night just filled up. We’ll open another table next week.",
  ),
  (
    2,
    "The relay is back online. Catching up on what I missed over coffee. #nostr",
  ),
  (3, "The deeper blue wins. Thanks for helping me pick."),
  (
    12,
    "Trading basil for a handful of fresh lemons might be the best deal I make all week.",
  ),
];
