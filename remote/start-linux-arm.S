    .syntax unified
    .arm
    .globl _start
    .type _start, "function"
_start:
    /* Linux/arm EABI initial stack: [argc, argv..., NULL, envp..., NULL],
     * sp 8-byte aligned. Same layout the QNX aarch64 start.S relies on. */
    ldr r0, [sp]        /* r0 = argc */
    add r1, sp, #4      /* r1 = argv = sp+4 */
    blx main            /* main(argc, argv); blx = interworking-safe */
    blx exit            /* exit(main's return in r0) */
    .size _start, .-_start