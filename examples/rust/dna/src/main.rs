//! The example from our Getting Started page.

use std::f32::consts::TAU;
use std::thread;
use std::time::Duration;

use itertools::Itertools as _;
use rand::Rng as _;
use rerun::RecordingStream;
use rerun::demo_util::{bounce_lerp, color_spiral};
use rerun::external::glam;

const NUM_POINTS: usize = 100;

#[derive(Debug, Clone, Copy)]
enum BenchmarkTransport {
    Grpc,
    Iceoryx2,
}

#[derive(Debug, Clone, Copy)]
enum BenchmarkFps {
    Fps30,
    Fps60,
    Fps120,
    Unlimited,
}

impl BenchmarkFps {
    fn fps(self) -> Option<f64> {
        match self {
            Self::Fps30 => Some(30.0),
            Self::Fps60 => Some(60.0),
            Self::Fps120 => Some(120.0),
            Self::Unlimited => None,
        }
    }

    fn frame_duration(self) -> Option<Duration> {
        self.fps().map(|fps| Duration::from_secs_f64(1.0 / fps))
    }
}

#[derive(Debug, Clone, Copy)]
enum BenchmarkImageSize {
    MiB1,
    MiB4,
    MiB8,
    MiB16,
    MiB32,
}

impl BenchmarkImageSize {
    fn resolution(self) -> [u32; 2] {
        match self {
            Self::MiB1 => [512, 512],
            Self::MiB4 => [1024, 1024],
            Self::MiB8 => [2048, 1024],
            Self::MiB16 => [2048, 2048],
            Self::MiB32 => [4096, 2048],
        }
    }

    fn bytes(self) -> usize {
        let [width, height] = self.resolution();

        width as usize * height as usize * 4
    }
}

#[derive(Debug, Clone, Copy)]
enum BenchmarkCameras {
    One = 1,
    Two = 2,
    Three = 3,
    Four = 4,
    Five = 5,
    Six = 6,
    Seven = 7,
    Eight = 8,
}

impl BenchmarkCameras {
    fn count(self) -> usize {
        self as usize
    }
}

#[derive(Debug, Clone, Copy)]
enum BenchmarkType {
    Dna,
    Camera,
}

#[derive(Debug)]
struct BenchmarkConfig {
    transport: BenchmarkTransport,
    benchmark_type: BenchmarkType,
    fps: BenchmarkFps,
    image_size: BenchmarkImageSize,
    cameras: BenchmarkCameras,
    iterations: usize,
}

impl Default for BenchmarkConfig {
    fn default() -> Self {
        Self {
            transport: BenchmarkTransport::Grpc,
            benchmark_type: BenchmarkType::Camera,
            fps: BenchmarkFps::Fps60,
            image_size: BenchmarkImageSize::MiB1,
            cameras: BenchmarkCameras::One,
            iterations: 1_000,
        }
    }
}

impl BenchmarkConfig {
    fn from_args() -> Result<Self, Box<dyn std::error::Error>> {
        let mut config = Self::default();

        let mut args = std::env::args().skip(1);
        let mut iterations_set = false;

        while let Some(arg) = args.next() {
            if arg == "--help" || arg == "-h" {
                println!(
                    "Benchmark arguments:\n\
                     --transport  grpc | iceoryx2\n\
                     --benchmark  dna | camera\n\
                     --fps        30 | 60 | 120 | unlimited\n\
                     --size       1 | 4 | 8 | 16 | 32\n\
                     --cameras    1 | 2 | 3 | 4 | 5 | 6 | 7 | 8\n\
                     --iterations Number of iterations"
                );

                std::process::exit(0);
            }

            let value = args
                .next()
                .ok_or_else(|| format!("Missing value for {arg}"))?;

            match arg.as_str() {
                "--transport" => {
                    config.transport = match value.as_str() {
                        "grpc" => BenchmarkTransport::Grpc,
                        "iceoryx2" => BenchmarkTransport::Iceoryx2,
                        _ => {
                            return Err(format!("Invalid transport: {value}").into());
                        }
                    };
                }

                "--benchmark" => {
                    config.benchmark_type = match value.as_str() {
                        "dna" => BenchmarkType::Dna,
                        "camera" => BenchmarkType::Camera,
                        _ => {
                            return Err(format!("Invalid benchmark: {value}").into());
                        }
                    };
                }

                "--fps" => {
                    config.fps = match value.as_str() {
                        "30" => BenchmarkFps::Fps30,
                        "60" => BenchmarkFps::Fps60,
                        "120" => BenchmarkFps::Fps120,
                        "unlimited" => BenchmarkFps::Unlimited,
                        _ => {
                            return Err(format!("Invalid FPS: {value}").into());
                        }
                    };
                }

                "--size" => {
                    config.image_size = match value.as_str() {
                        "1" => BenchmarkImageSize::MiB1,
                        "4" => BenchmarkImageSize::MiB4,
                        "8" => BenchmarkImageSize::MiB8,
                        "16" => BenchmarkImageSize::MiB16,
                        "32" => BenchmarkImageSize::MiB32,
                        _ => {
                            return Err(format!("Invalid image size: {value}").into());
                        }
                    };
                }

                "--cameras" => {
                    config.cameras = match value.as_str() {
                        "1" => BenchmarkCameras::One,
                        "2" => BenchmarkCameras::Two,
                        "3" => BenchmarkCameras::Three,
                        "4" => BenchmarkCameras::Four,
                        "5" => BenchmarkCameras::Five,
                        "6" => BenchmarkCameras::Six,
                        "7" => BenchmarkCameras::Seven,
                        "8" => BenchmarkCameras::Eight,
                        _ => {
                            return Err(format!("Invalid camera count: {value}").into());
                        }
                    };
                }

                "--iterations" => {
                    config.iterations = value.parse::<usize>()?;

                    if config.iterations == 0 {
                        return Err("Iterations must be greater than zero".into());
                    }

                    iterations_set = true;
                }

                _ => {
                    return Err(format!("Unknown argument: {arg}").into());
                }
            }
        }

        // Preserve the original DNA benchmark iteration count.
        if !iterations_set && matches!(config.benchmark_type, BenchmarkType::Dna) {
            config.iterations = 10_000;
        }

        Ok(config)
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    rerun::external::re_log::setup_logging();

    let config = BenchmarkConfig::from_args()?;

    println!("Benchmark configuration: {config:#?}");

    let mut total_logged_rows = 0usize;

    let rec: RecordingStream = match config.transport {
        BenchmarkTransport::Grpc => {
            rerun::RecordingStreamBuilder::new("dna").spawn_opts(&rerun::SpawnOptions {
                executable_path: Some("target/release/rerun".into()),
                new: true,
                ..Default::default()
            })?
        }

        BenchmarkTransport::Iceoryx2 => {
            rerun::RecordingStreamBuilder::new("dna").spawn_iceoryx2_sink()?
        }
    };

    if matches!(config.benchmark_type, BenchmarkType::Dna) {
        let num_iterations = config.iterations;
        const NUM_STRUCTURES: usize = 5;

        let (points1, colors1) = color_spiral(NUM_POINTS, 2.0, 0.02, 0.0, 0.1);

        let (points2, colors2) = color_spiral(NUM_POINTS, 2.0, 0.02, TAU * 0.5, 0.1);

        let lines: Vec<[glam::Vec3; 2]> = std::iter::zip(&points1, &points2)
            .map(|(&p1, &p2)| (p1, p2).into())
            .collect_vec();

        rec.set_duration_secs("stable_time", 0f64);

        // Create static DNA structures
        for structure_id in 0..NUM_STRUCTURES {
            let path = format!("dna/structure_{structure_id}");

            rec.log_static(
                format!("{path}/left"),
                &rerun::Points3D::new(points1.iter().copied())
                    .with_colors(colors1.iter().copied())
                    .with_radii([0.08]),
            )?;

            total_logged_rows += 1;

            rec.log_static(
                format!("{path}/right"),
                &rerun::Points3D::new(points2.iter().copied())
                    .with_colors(colors2.iter().copied())
                    .with_radii([0.08]),
            )?;

            total_logged_rows += 1;

            rec.log_static(
                format!("{path}/scaffolding"),
                &rerun::LineStrips3D::new(lines.iter().cloned())
                    .with_colors([rerun::Color::from_rgb(128, 128, 128)]),
            )?;

            total_logged_rows += 1;
        }

        // Deterministic random offsets
        use rand::SeedableRng;

        let mut rng = rand::rngs::StdRng::seed_from_u64(42);

        let offsets = (0..NUM_POINTS).map(|_| rng.random::<f32>()).collect_vec();

        // Benchmark loop
        for i in 0..num_iterations {
            let time = i as f32 * 0.01;

            rec.set_duration_secs("stable_time", time as f64);

            for structure_id in 0..NUM_STRUCTURES {
                let path = format!("dna/structure_{structure_id}");

                let times = offsets
                    .iter()
                    .map(|offset| time + offset + structure_id as f32)
                    .collect_vec();

                let beads = std::iter::zip(&lines, &times)
                    .map(|(&[p1, p2], &time)| bounce_lerp(p1, p2, time))
                    .collect_vec();

                let colors = times
                    .iter()
                    .map(|time| bounce_lerp(80.0, 230.0, time * 2.0) as u8)
                    .map(|c| rerun::Color::from_rgb(c, c, c))
                    .collect_vec();

                // Log animated points
                rec.log(
                    format!("{path}/scaffolding/beads"),
                    &rerun::Points3D::new(beads)
                        .with_colors(colors)
                        .with_radii([0.06]),
                )?;

                total_logged_rows += 1;

                // Log transformation
                rec.log(
                    &*path,
                    &rerun::archetypes::Transform3D::from_rotation(rerun::RotationAxisAngle::new(
                        glam::Vec3::Z,
                        rerun::Angle::from_radians(time / 4.0 * TAU),
                    ))
                    .with_translation([structure_id as f32 * 5.0, 0.0, 0.0]),
                )?;

                total_logged_rows += 1;
            }
        }
    } else {
        let num_iterations = config.iterations;
        let num_cameras = config.cameras.count();

        let [width, height] = config.image_size.resolution();
        let image_size = config.image_size.bytes();

        use rand::SeedableRng;

        let mut rng = rand::rngs::StdRng::seed_from_u64(42);

        // Generate deterministic random images for all cameras.
        let images: Vec<Vec<u8>> = (0..num_cameras)
            .map(|_| (0..image_size).map(|_| rng.random::<u8>()).collect())
            .collect();

        // Create individual entity paths.
        let camera_paths: Vec<String> = (0..num_cameras)
            .map(|id| format!("benchmark/camera_{id}"))
            .collect();

        let frame_duration = config.fps.frame_duration();

        let benchmark_start = std::time::Instant::now();

        // Benchmark loop.
        for i in 0..num_iterations {
            let frame_start = std::time::Instant::now();

            let time = match config.fps.fps() {
                Some(fps) => i as f64 / fps,
                None => benchmark_start.elapsed().as_secs_f64(),
            };

            rec.set_duration_secs("stable_time", time);

            for camera_id in 0..num_cameras {
                rec.log(
                    camera_paths[camera_id].as_str(),
                    &rerun::Image::from_rgba32(images[camera_id].clone(), [width, height]),
                )?;

                total_logged_rows += 1;
            }

            // Maintain the configured FPS per camera.
            if let Some(duration) = frame_duration {
                std::thread::sleep(duration.saturating_sub(frame_start.elapsed()));
            }
        }

        let elapsed = benchmark_start.elapsed().as_secs_f64();

        let actual_fps_per_camera = num_iterations as f64 / elapsed;

        let total_images_per_sec = total_logged_rows as f64 / elapsed;

        let total_payload_bytes = total_logged_rows as u64 * image_size as u64;

        let total_payload_mib = total_payload_bytes as f64 / (1024.0 * 1024.0);

        println!("----------------------------------------");
        println!("Camera benchmark finished");
        println!("Transport: {:?}", config.transport);
        println!("Target FPS: {:?}", config.fps);
        println!("Camera count: {num_cameras}");
        println!("Image resolution: {width} x {height}");
        println!(
            "Image size: {:.2} MiB",
            image_size as f64 / (1024.0 * 1024.0)
        );
        println!("Iterations: {num_iterations}");
        println!("Actual FPS per camera: {actual_fps_per_camera:.2}");
        println!("Total images per second: {total_images_per_sec:.2}");
        println!("Logging duration: {elapsed:.3} s");
        println!("Total logged rows: {total_logged_rows}");
        println!("Logged payload: {total_payload_mib:.2} MiB");
        println!(
            "SDK logging throughput: {:.2} MiB/s",
            total_payload_mib / elapsed
        );
        println!("----------------------------------------");
    }

    println!("Total logged rows: {total_logged_rows}");

    // Flush all benchmark data
    rec.flush_blocking()?;

    // Give the Viewer time to process pending data
    thread::sleep(Duration::from_secs(30));

    // Send the expected number of rows with the stop signal
    rec.log(
        "benchmark/stop",
        &rerun::Scalars::new([total_logged_rows as f64]),
    )?;

    rec.flush_blocking()?;

    Ok(())
}
