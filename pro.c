#define _GNU_SOURCE         // Ενεργοποιει GNU extensions (asprintf, pthread extensions)
#include <stdio.h>          
#include <stdlib.h>         
#include <stdint.h>         //(uint64_t κλπ)
#include <string.h>         
#include <unistd.h>         // getpid, usleep, close
#include <errno.h>          // errno, EEXIST, EINTR
#include <time.h>           
#include <fcntl.h>          // O_CREAT, O_EXCL flags
#include <sys/mman.h>       // shm_open, mmap
#include <sys/stat.h>       // permissions
#include <semaphore.h>      // POSIX semaphores
#include <signal.h>         // signal handling
#include <pthread.h>        // pthreads (receiver thread)
#include <sys/types.h>      // pid_t

// Ονοματα shared memory & semaphores 
#define SHM_NAME "/dialog_shm_v1_mac"                       // ανομα shared memory object
#define SEM_GLOBAL_NAME "/dialog_global_sem_v1_mac"         // Global semaphore για shared state
#define DIALOG_MUTEX_NAME_FMT "/dialog_mutex_v1_mac_%d"     // Mutex semaphore ανα dialog slot
#define DIALOG_MSGSEM_NAME_FMT "/dialog_msg_v1_mac_%d"      // Message semaphore ανα dialog slot


#define MAX_DIALOGS 16          
#define MAX_PARTICIPANTS 8      
#define MSG_RING_CAP 64         // Χωρητικοτητα ring buffer μηνυμάτων
#define PAYLOAD_LEN 256         // Μεγιστο μήκος μηνύματος


typedef uint64_t dialog_id_t;   // Μοναδικο ID dialog
typedef uint64_t msg_id_t;      // Μοναδικο ID μηνυματος


typedef struct {
    pid_t pid;          // PID διεργασιας συμμετεχοντα
    int active;         // 1 αν ειναι ενεργος
} participant_t;

typedef struct {
    msg_id_t msg_id;                // Global ID μηνυματος
    pid_t sender_pid;               // PID αποστολεα
    char payload[PAYLOAD_LEN];      // Κειμενο μηνυματος
    uint8_t remaining_reads;        // Ποσοι συμμετεχοντες δεν το εχουν διαβασει
    uint16_t read_bitmap;           // Bitmap ποιοι το εχουν διαβασει
    dialog_id_t dialog_id;          // Σε ποιο dialog ανηκει
} message_t;

// Περιγραφή dialog 
typedef struct {
    int used;                           // Αν το slot χρησιμοποιειται
    dialog_id_t dialog_id;              // ID dialog
    int participants_count;             // Πληθος ενεργων συμμετεχοντων
    participant_t participants[MAX_PARTICIPANTS];   // Πινακας συμμετεχοντων

    message_t msgs[MSG_RING_CAP];       // Ring buffer μηνυματων
    int head;                           // Δεικτης πρωτου μηνθματος
    int tail;                           // Δεικτης επομενης εγγραφης
    int count;                          // Πληθος μηνυματων στο buffer

    int terminated;                     // Αν εχει σταλει TERMINATE
} dialog_t;

// Shared memory layout 
typedef struct {
    int active_dialogs;             // Πληθος ενεργων dialogs
    uint64_t global_msg_counter;    // Global μετρητης μηνυματων
    dialog_t dialogs[MAX_DIALOGS];  // ολα τα dialogs
} shared_region_t;

//Global process state
static shared_region_t *g_shm = NULL;       // Pointer στο shared memory
static int g_shm_fd = -1;                   // File descriptor shared memory
static int g_creator = 0;                   // Αν η διεργασια δημιουργησε το SHM

static sem_t *g_global_sem = NULL;                  // Global semaphore
static sem_t *g_dialog_mutexes[MAX_DIALOGS] = {0};  // Mutex ανα dialog
static sem_t *g_dialog_msgsems[MAX_DIALOGS] = {0};  // Message sem ανα dialog

static dialog_t *g_dialog = NULL;       // Τρεχον dialog
static int g_dialog_slot = -1;          // Slot dialog
static int g_participant_slot = -1;     // Slot συμμετεχοντα
static dialog_id_t g_dialog_id = 0;     // ID dialog

static volatile int g_should_exit = 0;      // Flag εξόδου main
static volatile int g_receiver_running = 1; // Flag receiver thread

// Δημιουργια ονοματος semaphore mutex 
static void sem_name_for_mutex(int slot, char *buf, size_t bufsz) {
    snprintf(buf, bufsz, DIALOG_MUTEX_NAME_FMT, slot);
}
// Δημιουργια ονοματος semaphore μηνυματων 
static void sem_name_for_msgsem(int slot, char *buf, size_t bufsz) {
    snprintf(buf, bufsz, DIALOG_MSGSEM_NAME_FMT, slot);
}

/* Error exit */
static void fatal(const char *m) {
    perror(m);
    exit(EXIT_FAILURE);
}

// ανοιγμα η δημιουργια shared memory 
static void open_or_create_shm() {              // ειτε δημιουργει το shared memory ειτε ανοιγει ενα ηδη υπαρχον
    size_t shm_size = sizeof(shared_region_t);  // bytes χρειαζεται το shared memory -> οσο το struct που περιεχει ολα τα dialogs
    
    g_shm_fd = shm_open(
        SHM_NAME,               // Σταθερο ονομα shared memory object
     O_RDWR | O_CREAT | O_EXCL, // ανοιγμα για read/write,
                                // δημιουργια ΚΑΙ απαιτηση να ΜΗΝ υπαρχει ηδη
      0600);                    // Δικαιωματα: rw--...


    if (g_shm_fd >= 0) {        // αν >= 0 τοτε το shared memory ΔΕΝ υπηρχε και το δημιουργησαμε εμεις
        g_creator = 1;          //initialize καθως αυτη η διεργασια ειναι ο creator
        if (ftruncate(g_shm_fd, shm_size) != 0) fatal("ftruncate"); // οριζουμε το τελικο μεγεθος γιατι χωρις αυτο, το SHM εχει μεγεθος 0 bytes
    } else {
        if (errno == EEXIST) {  // Η αποτυχια οφειλεται στο τι το SHM υπαρψει ηδη
            g_shm_fd = shm_open(SHM_NAME,
             O_RDWR,            // ανοιγμα μονο για read/write
              0600);
            if (g_shm_fd < 0) fatal("shm_open existing");
            g_creator = 0;      //δεν ειναι creator γιαυτο δεν κανουμε initialize
        } else {
            fatal("shm_open");
        }
    }

    void *addr = mmap(NULL,  // διαλεγει virtual address
     shm_size,               // Μέγεθος mapping
     PROT_READ | PROT_WRITE, // αναγνωση και εγγραφη
     MAP_SHARED,             // οι αλλαγες να φαινονται σε ολες τις διεργασιες
      g_shm_fd,
       0);                  // offset
    if (addr == MAP_FAILED) fatal("mmap");  // ελεγχουμε αν το mmap απετυχε
    g_shm = (shared_region_t*)addr;

    if (g_creator) {                // βλεπουμε αν η διεργασαα ειναι η πρωτη που δημιουργησε το shared memory
        memset(g_shm, 0, shm_size); // μηδενιζουμε ολη τη shared memory
        g_shm->active_dialogs = 0;
        g_shm->global_msg_counter = 0;
    }
}

/* Create/open global semaphore */
static void open_global_sem() { // βλεπουμε αν αυτη η διεργασια ειναι δημιουργοσ του shared memory
    if (g_creator) {            // προσπαθει να δημιουργησει το semaphore με O_CREAT | O_EXCL (O_EXCL = fail αν ηδη υπαρχει)
        g_global_sem = sem_open(SEM_GLOBAL_NAME, O_CREAT | O_EXCL, 0600, 1);
        if (g_global_sem == SEM_FAILED) {
            if (errno == EEXIST) {
                g_global_sem = sem_open(SEM_GLOBAL_NAME, 0);
                if (g_global_sem == SEM_FAILED) fatal("sem_open global existing");
            } else fatal("sem_open global create");
        }
    } else {
        g_global_sem = sem_open(SEM_GLOBAL_NAME, 0);
        if (g_global_sem == SEM_FAILED) {
            // Αν ο δημιουργος δεν εχει ακομα δημιουργησει πληρως το semaphore
            // Προσπαθουμε fallback με O_CREAT (θα δημιουργησει αν δεν υπαρχει)
            g_global_sem = sem_open(SEM_GLOBAL_NAME, O_CREAT, 0600, 1);
            if (g_global_sem == SEM_FAILED) fatal("sem_open global fallback create");
        }
    }
}

// Create/open per-dialog semaphores (mutex=1, msgsem=0) for a slot (if creator, initialize) 
static int setup_dialog_sems_for_slot(int slot, int creator) {
    char namebuf[128];              // Buffer για το ονομα του semaphore
    sem_t *m = NULL;                // Δεικτης για το mutex semaphore
    sem_t *ms = NULL;               // Δεικτης για το message-count semaphore

    sem_name_for_mutex(slot, namebuf, sizeof(namebuf)); 
    if (creator) {                                      
        // Δημιουργία του ονόματος για το mutex του συγκεκριμένου slot
        // προσπαθουμε να δημιουργησουμε νεο semaphore αρχικη τιμη 1, σημαινει "μη κλειδωμενο"
        m = sem_open(namebuf, O_CREAT | O_EXCL, 0600, 1);
        if (m == SEM_FAILED) {
            if (errno == EEXIST) {          // Αν υπαρχει ηδη το semaphore ανοιγουμε το υπαρχον
                m = sem_open(namebuf, 0);
                if (m == SEM_FAILED) fatal("sem_open mutex existing");
            } else fatal("sem_open mutex create");
        }
    } else {
        // αν δεν ειμαστε ο creator (joiner) , απλα ανοιγουμε το υπαρχον mutex
        m = sem_open(namebuf, 0);
        if (m == SEM_FAILED) {
            m = sem_open(namebuf, O_CREAT, 0600, 1);
            if (m == SEM_FAILED) fatal("sem_open mutex fallback");
        }
    }
    // Δημιουργια του ονοματος για το message-count semaphore
    sem_name_for_msgsem(slot, namebuf, sizeof(namebuf));
    if (creator) {     // δημιουργει νεο message semaphore με αρχική τιμή 0(0 γιατί δεν υπάρχουν ακόμα μηνύματα)
        ms = sem_open(namebuf, O_CREAT | O_EXCL, 0600, 0);
        if (ms == SEM_FAILED) {
            if (errno == EEXIST) {
                ms = sem_open(namebuf, 0);
                if (ms == SEM_FAILED) fatal("sem_open msg existing");
            } else fatal("sem_open msg create");
        }
    } else {
        ms = sem_open(namebuf, 0);
        if (ms == SEM_FAILED) {
            // fallback αν δεν υπαρχει ακαμα: δημιουργουμε με αρχικη τιμη 0
            ms = sem_open(namebuf, O_CREAT, 0600, 0);
            if (ms == SEM_FAILED) fatal("sem_open msg fallback");
        }
    }
    // Αποθηκευση των δεικτων στους global πινακες για ευκολη προσβαση
    g_dialog_mutexes[slot] = m;
    g_dialog_msgsems[slot] = ms;
    return 0;
}

// Create a new dialog slot 
static int create_dialog_slot(dialog_id_t dialog_id) { //lock semaphore για αποκλειστικη προσβαση
    if (sem_wait(g_global_sem) != 0) fatal("sem_wait global");

    int slot = -1; // κραταει το index του ελευθερου slot

    for (int i = 0; i < MAX_DIALOGS; ++i) { // scan ολα τα διαθεσιμα dialog slots
        if (!g_shm->dialogs[i].used) { slot = i; break; } // αποθηκευση index και σταματαμε την αναζητηση
    }
    if (slot == -1) {              // αν δεν βρεθηκε κανενα slot
        sem_post(g_global_sem);    // αποδεσμευση global semaphore
        fprintf(stderr, "No free dialog slots\n");
        return -1;
    }
    // initialize dialog header
    dialog_t *d = &g_shm->dialogs[slot];  // δεικτης στο dialog struct του επιλεγμενου slot
    d->used = 1;                          // το dialog slot ειναι πλεον σε χρηση
    d->dialog_id = dialog_id;             // μοναδικο dialog ID
    d->participants_count = 0;
    d->head = d->tail = d->count = 0;    // δεικτης πρωτου μηνυματος, επομενης εγγραφης ,αριθμος μηνυματων στο buffer
    d->terminated = 0;                   // Το dialog δεν είναι τερματισμένο
    for (int p = 0; p < MAX_PARTICIPANTS; ++p) {
        d->participants[p].active = 0;  // κανενας participant ενεργος
        d->participants[p].pid = 0;
    }
    g_shm->active_dialogs++;
    // semaphores για το dialog slot
    if (setup_dialog_sems_for_slot(slot, 1) != 0) { // creator = 1 γιατι αυτος που δημιουργει το dialog τα αρχικοποιει
        sem_post(g_global_sem);
        return -1;
    }
    sem_post(g_global_sem);
    return slot;
}

/* Find dialog slot by id */
static int find_dialog_slot(dialog_id_t id) {
    if (sem_wait(g_global_sem) != 0) fatal("sem_wait global");  // lock semaphore για ασφαλη προσβαση
    int slot = -1;      //κραταει το slot αν βρεθει το dialog
    for (int i = 0; i < MAX_DIALOGS; ++i) {// ελεγχουμε αν το slot χρησιμοποιειται και αν το dialog_id ταιριαζει με αυτο που θελουμε
        if (g_shm->dialogs[i].used && g_shm->dialogs[i].dialog_id == id) {
            slot = i;       // αν βρέθηκε το dialog αποθηκευετε το slot
            break;
        }
    }
    sem_post(g_global_sem);
    return slot; // το slot αν βρεθηκε ή -1
}


static int join_dialog(dialog_t *d, int slot) {
    // ελεγχουμε αν τα semaphores του dialog slot ειναι ηδη ανοιχτα σε αυτη τη διεργασια
    if (!g_dialog_mutexes[slot] || !g_dialog_msgsems[slot]) {
        // αν οχι, ανοίγουμε (η κανουμε create fallback) τα υπαρχοντα semaphores (creator = 0 γιατι απλα συμμετεχουμε στο dialog)
        setup_dialog_sems_for_slot(slot, 0);
    }
    // Κλειδωμα του dialog mutex (προστατευει την τροποποιηση του πινακα participants)
    if (sem_wait(g_dialog_mutexes[slot]) != 0) fatal("sem_wait dialog mutex join");
    int pslot = -1;  // κραταει το index του participant
    for (int i = 0; i < MAX_PARTICIPANTS; ++i) {
        if (!d->participants[i].active) {  // // αν βρεθει ανενεργος participant
            d->participants[i].active = 1;  // σημειβνουμε οτι ο participant ειναι πλεον ενεργος
            d->participants[i].pid = getpid();  // αποθηκευουμε το PID της τρεχουσας διεργασιας
            d->participants_count++;
            pslot = i;                  // save το participant slot
            break;
        }
    }
    sem_post(g_dialog_mutexes[slot]);
    return pslot;
}


static inline void set_participant_bit(message_t *m, int slot) {
    // Θετω 1 το bit που αντιστοιχει στο συγκεκριμενο participant slot στο read_bitmap του μηνυματος
    // (1u << slot) δημιουργει μασκα με 1 στο bit slot
    m->read_bitmap |= (1u << slot);
}
static inline int test_participant_bit(message_t *m, int slot) {
    // ελεγχουμε αν το bit που αντιστοιχει στο συγκεκριμενο participant slot ειναι ηδη 1 στο read_bitmap
    // 1 ο participant έχει διαβάσει το μήνυμα και 0 δεν το εχει διαβασει ακομα
    return (m->read_bitmap & (1u << slot)) != 0;
}

static void cleanup_head_locked(dialog_t *d) {
    while (d->count > 0) {          // οσο υπαρχουν μηνυματα στο ring buffer
        message_t *m = &d->msgs[d->head];  // παιρνουμε δεικτη το παλαιοτερο μηνυμα (το μηνυμα που βρισκεται πανω πανω στο buffer)
        if (m->remaining_reads == 0) {     // // αν το μηνυμα εχει διαβαστει από ολους τους συμμετεχοντες
            d->head = (d->head + 1) % MSG_RING_CAP;  // μετακινουμε το head στο επομενο στοιχειο του ring buffer
            d->count--;
        } else break;
    }
}

static int send_message(int slot, int my_slot, const char *payload) {
    dialog_t *d = &g_shm->dialogs[slot];    // δείκτης στο dialog struct μέσα στη shared memory
    sem_t *mutex = g_dialog_mutexes[slot];  // Mutex semaphore για προστασία του συγκεκριμένου dialog
    sem_t *msgsem = g_dialog_msgsems[slot]; // Counting semaphore για ειδοποίηση νέων μηνυμάτων
    if (sem_wait(mutex) != 0) fatal("sem_wait send mutex");  // κλείδωμα του dialog mutex πριν τροποποιήσουμε το ring buffer

    while (d->count == MSG_RING_CAP) {     // αν ring buffer είναι γεμάτο
        sem_post(mutex);    // Αποδέσμευση του mutex ώστε άλλοι να μπορέσουν να διαβάσουν
        usleep(20000);      // Μικρή αναμονή για αποφυγή καθαρού busy-wait
        if (sem_wait(mutex) != 0) fatal("sem_wait send mutex retry");
    }

    message_t *m = &d->msgs[d->tail];               // Παίρνουμε δείκτη στη θέση εγγραφής του ring buffer
    m->msg_id = ++g_shm->global_msg_counter;        // δινουμε μοναδικο message ID 
    m->sender_pid = d->participants[my_slot].pid;   // Αποθήκευση PID του αποστολέα
    strncpy(m->payload, payload, PAYLOAD_LEN-1);    // Αντιγραφή του payload στο μήνυμα με προστασία overflow
    m->payload[PAYLOAD_LEN-1] = '\0';               // Εξασφάλιση ότι το string είναι πάντα null-terminated
    m->dialog_id = d->dialog_id;                    // Αποθήκευση του dialog ID στο μήνυμα
    m->remaining_reads = (uint8_t)d->participants_count;        // Αποθήκευση του dialog ID στο μήνυμα
    m->read_bitmap = 0;             // Αρχικοποίηση bitmap δηλαδη κανένας participant δεν το έχει διαβάσει

    d->tail = (d->tail + 1) % MSG_RING_CAP;         // Μετακίνηση του tail στην επόμενη θέση 
    d->count++;

    if (strcmp(payload, "TERMINATE") == 0) d->terminated = 1;  // Αν το payload είναι "TERMINATE", σταματαει

    int inform = d->participants_count;
    for (int i = 0; i < inform; ++i) sem_post(msgsem);

    sem_post(mutex);
    return 0;
}


static void *receiver_loop(void *arg) {
    int slot = *(int*)arg;                      // Το dialog slot index περνάει ως όρισμα στο thread
    dialog_t *d = &g_shm->dialogs[slot];        // Δείκτης στο dialog της shared memory
    int my_slot = g_participant_slot;           // Το participant slot της τρέχουσας διεργασίας

    while (g_receiver_running) {                // Ο receiver τρέχει όσο το flag είναι ενεργό
        // περιμενουμε για νεο μηνυμα (δηλαδη κάθε sem_post αντιστοιχεί στο οτι κάποιος έχει κάτι να διαβάσει)
        if (sem_wait(g_dialog_msgsems[slot]) != 0) {        // Αν διακοπεί από signal ξαναπροσπαθούμε
            if (errno == EINTR) continue;
            fatal("sem_wait msgsem");
        }

        if (sem_wait(g_dialog_mutexes[slot]) != 0) fatal("sem_wait mutex recv");

        int found = 0;          // δείχνει αν βρέθηκε μήνυμα
        // Σάρωση του ring buffer ξεκινώντας από το head
        // scanned = πόσα στοιχεία εξετάσαμε
        // idx = τωρινο index στο ring buffer
        for (int scanned = 0, idx = d->head; scanned < d->count; scanned++, idx = (idx+1)%MSG_RING_CAP) {
            message_t *m = &d->msgs[idx];               // Παίρνουμε δείκτη στο τρέχον μήνυμα
            if (!test_participant_bit(m, my_slot)) {    // Αν αυτός ο participant δεν έχει διαβάσει το μήνυμα
                char local_payload[PAYLOAD_LEN];        // αντίγραφο του payload
                strncpy(local_payload, m->payload, PAYLOAD_LEN);    // Αντιγραφή του payload από shared memory
                set_participant_bit(m, my_slot);        //  ο participant διάβασε το μήνυμα
                if (m->remaining_reads > 0) m->remaining_reads--;
                if (m->remaining_reads == 0) cleanup_head_locked(d);    // Αν το μήνυμα διαβάστηκε από όλους τοτε καθαρίζουμε το head του ring buffer

                found = 1;      // βρέθηκε μήνυμα
                int is_term = (strcmp(local_payload, "TERMINATE") == 0);    // ελεγχουμε αν πρόκειται για μήνυμα τερματισμού
                pid_t sender = m->sender_pid;                               // save το PID του αποστολέα
                sem_post(g_dialog_mutexes[slot]);                           // Αποδέσμευση mutex πριν την εκτύπωση

                printf("\n[RECV from pid %d] %s\n> ", (int)sender, local_payload);
                fflush(stdout);

                if (is_term) {
                    g_should_exit = 1;          // Ο participant πρέπει να φύγει από το dialog
                    g_receiver_running = 0;
                }
                break;
            }
        }
        if (!found) {      // αν δεν βρήκαμε unread μήνυμα
            // Αποδέσμευση του mutex
            sem_post(g_dialog_mutexes[slot]);
        }

        // Αν το dialog έχει τερματιστεί ΚΑΙ δεν υπάρχουν άλλα μηνύματα
        if (d->terminated && d->count == 0) {
            g_should_exit = 1;      // Σηματοδοτούμε έξοδο της διεργασίας
            g_receiver_running = 0; // Τερματίζουμε το receiver thread
        }
    }
    return NULL;
}


static void leave_dialog_cleanup(int slot, int my_slot) {
    dialog_t *d = &g_shm->dialogs[slot];
    if (sem_wait(g_dialog_mutexes[slot]) != 0) fatal("sem_wait leave mutex");

    for (int scanned = 0, idx = d->head; scanned < d->count; scanned++, idx = (idx+1)%MSG_RING_CAP) {
        message_t *m = &d->msgs[idx];
        if (!test_participant_bit(m, my_slot)) {        // Αν ο participant δεν έχει διαβάσει αυτό το μήνυμα
            set_participant_bit(m, my_slot);            // το διάβασε τώρα
            if (m->remaining_reads > 0) m->remaining_reads--;
        }
    }
    cleanup_head_locked(d); // Καθαρίζουμε από την αρχή του buffer όσα μηνύματα έχουν πλέον διαβαστεί από όλους

    d->participants[my_slot].active = 0;
    d->participants[my_slot].pid = 0;
    if (d->participants_count > 0) d->participants_count--; // Μειώνουμε το πλήθος των ενεργών participants

    int now_zero = (d->participants_count == 0);    // ελεγχουμε αν ο dialog δεν έχει πλέον κανενα participant

    if (now_zero && d->terminated) {    // Αν είμαστε ο τελευταίος participant και ο dialog έχει τερματιστεί

        if (sem_wait(g_global_sem) != 0) fatal("sem_wait global in leave cleanup");     // Κλειδώνουμε το global semaphore για αλλαγές στη shared δομή
        d->used = 0;        // Απελευθερώνουμε το dialog slot
        g_shm->active_dialogs--;
        sem_post(g_global_sem); // Αποδέσμευση global semaphore

        // unlink semaphores for this slot (only when last participant left and dialog closed)
        char namebuf[128];
        sem_name_for_mutex(slot, namebuf, sizeof(namebuf));     // Δημιουργία ονόματος mutex semaphore
        sem_unlink(namebuf);                                    // Διαγραφή του mutex semaphore από το σύστημα
        sem_name_for_msgsem(slot, namebuf, sizeof(namebuf));    // Δημιουργία ονόματος message semaphore
        sem_unlink(namebuf);                                    // Διαγραφή του message semaphore από το σύστημα
    }

    sem_post(g_dialog_mutexes[slot]);
}

/*
static void global_cleanup() {
    if (g_dialog && g_participant_slot >= 0) {          // Αν η διεργασία συμμετέχει σε dialog και έχει έγκυρο participant slot
        leave_dialog_cleanup(g_dialog_slot, g_participant_slot);    //leave από το dialog
        g_participant_slot = -1;                        // Μηδενίζουμε το participant slot για ασφάλεια
    }

    if (g_global_sem) { sem_close(g_global_sem); g_global_sem = NULL; } // Κλείνουμε το global semaphore που άνοιξε αυτή η διεργασία
    for (int i = 0; i < MAX_DIALOGS; ++i) {         // Κλείνουμε όλα τα per-dialog semaphores που άνοιξε αυτή η διεργασία
        if (g_dialog_mutexes[i]) { sem_close(g_dialog_mutexes[i]); g_dialog_mutexes[i] = NULL; }   // Κλείσιμο mutex semaphore του dialog i
        if (g_dialog_msgsems[i]) { sem_close(g_dialog_msgsems[i]); g_dialog_msgsems[i] = NULL; }   // Κλείσιμο message semaphore του dialog i 
    }

    
    if (g_shm) {
        int unlink_needed = 0;      // δείχνει αν πρέπει να γίνει unlink των shared πόρων
        if (sem_wait(g_global_sem) == 0) {      // Κλειδώνουμε το global semaphore για ασφαλή έλεγχο
            if (g_shm->active_dialogs == 0) unlink_needed = 1;      // Αν δεν υπάρχουν ενεργά dialogs
            sem_post(g_global_sem);             // Αποδέσμευση global semaphore
        }   
        munmap(g_shm, sizeof(shared_region_t));
        g_shm = NULL;
        close(g_shm_fd);        // Κλείνουμε το file descriptor της shared memory
        g_shm_fd = -1;

        if (unlink_needed) {        // Αν αυτή η διεργασία είναι η τελευταία αφαιρούμε οριστικά τους shared πόρους
            shm_unlink(SHM_NAME);   // Διαγραφή του shared memory object
            sem_unlink(SEM_GLOBAL_NAME);    // Διαγραφή του global semaphore
        }
    }
}
*/

static void sigint_handler(int sig) {
    // Αγνοούμε το όρισμα sig για να αποφύγουμε warning ( για οποιοδηποτε signal)
    (void)sig;
    g_should_exit = 1;  //για να σταματησει το main loop
    g_receiver_running = 0;   // Σταματάμε το receiver thread
}

/* parse hex dialog id */
static int parse_hex_dialog_id(const char *s, dialog_id_t *out) {
    if (!s || !out) return -1;        // ελεγχουμε για έγκυρους δείκτες ( αν το string ή το output pointer είναι NULL επιστρέφουμε σφάλμα)
    char *end;    // Δείκτης για να ελέγξουμε που σταμάτησε η μετατροπή
    unsigned long long v = strtoull(s, &end, 0);   // Μετατρέπει το string σε unsigned long long ( 0 σημαίνει ότι θα θεωρηθει hex)
    if (end == s) return -1;        // Αν δεν έγινε καμία μετατροπή (end δείχνει στην αρχή του string) σφάλμα
    *out = (dialog_id_t)v;      // Αντιγράφουμε την τιμή στο output τύπο dialog_id_t
    return 0;
}

int main(int argc, char **argv) {
    if (argc < 2) {
        fprintf(stderr, "Usage: %s --create  OR  %s --join <hex_dialog_id>\n", argv[0], argv[0]);
        exit(EXIT_FAILURE);
    }

    signal(SIGINT, sigint_handler);   // handler για SIGINT 

    open_or_create_shm();       // Ανοίγουμε την shared memory
    open_global_sem();          // Ανοίγουμε το global semaphore

    if (strcmp(argv[1], "create") == 0) {
        // Δημιουργούμε μοναδικό dialog_id βασισμένο στο χρόνο και PID
        dialog_id_t id = ((dialog_id_t)time(NULL) << 32) ^ (dialog_id_t)getpid();
        int slot = create_dialog_slot(id);        // Δημιουργούμε ένα νέο slot για τον διάλογο
        if (slot < 0) {
            fprintf(stderr, "Failed to create dialog\n");
            exit(EXIT_FAILURE);
        }
        printf("Created dialog 0x%016llx (slot %d)\n", (unsigned long long)id, slot);   // Εκτύπωση πληροφοριών δημιουργίας διαλόγου
        // Εκτύπωση πληροφοριών δημιουργίας διαλόγου
        g_dialog_slot = slot;
        g_dialog = &g_shm->dialogs[slot];
        g_dialog_id = id;
    } else if (strcmp(argv[1], "join") == 0 && argc >= 3) {
        dialog_id_t id;
        // Μετατρέπουμε το hex string σε dialog_id
        if (parse_hex_dialog_id(argv[2], &id) != 0) {
            fprintf(stderr, "Invalid dialog id: %s\n", argv[2]);
            exit(EXIT_FAILURE);
        }
        int slot = find_dialog_slot(id);        // Βρίσκουμε το slot του διαλόγου
        if (slot < 0) {
            fprintf(stderr, "Dialog 0x%016llx not found\n", (unsigned long long)id);
            exit(EXIT_FAILURE);
        }
        // Ανοίγουμε τα απαραίτητα semaphores για αυτό το slot
        setup_dialog_sems_for_slot(slot, 0);
         // Αποθηκεύουμε τον slot και pointer στο global state
        g_dialog_slot = slot;
        g_dialog = &g_shm->dialogs[slot];
        g_dialog_id = id;
        printf("Joining dialog 0x%016llx (slot %d)\n", (unsigned long long)id, slot);
    } else {
        fprintf(stderr, "Invalid arguments\n");
        exit(EXIT_FAILURE);
    }

    // Εγγραφή ως συμμετέχων στον διάλογο
    int pslot = join_dialog(g_dialog, g_dialog_slot);
    if (pslot < 0) {
        fprintf(stderr, "Failed to join dialog (full?)\n");
        exit(EXIT_FAILURE);
    }
    // Αποθήκευση του slot συμμετέχοντα
    g_participant_slot = pslot;
    printf("Joined dialog slot=%d, pid=%d\n", pslot, (int)getpid());

    // Εκκίνηση thread λήψης μηνυμάτων
    pthread_t rthr;
    int argslot = g_dialog_slot;
    if (pthread_create(&rthr, NULL, receiver_loop, &argslot) != 0) fatal("pthread_create");

    // Loop για αποστολή μηνυμάτων από τον χρήστη
    char line[512];
    printf("Type a line to send. 'TERMINATE' to terminate dialog, '/exit' to leave locally.\n> ");
    fflush(stdout);
    while (!g_should_exit && fgets(line, sizeof(line), stdin) != NULL) {
        // Αφαιρούμε το newline στο τέλος
        size_t L = strlen(line);
        if (L > 0 && line[L-1] == '\n') line[L-1] = '\0';
        // Έλεγχος για εντολή τοπικής εξόδου
        if (strcmp(line, "/exit") == 0) {
            printf("Leaving dialog locally...\n");
            g_should_exit = 1;
            break;
        } 
        // Αποστολή του μηνύματος στον διάλογο
        if (send_message(g_dialog_slot, g_participant_slot, line) != 0) {
            fprintf(stderr, "Failed to send message\n");
            break;
        }
        // Αποστολή του μηνύματος στον διάλογο
        if (strcmp(line, "TERMINATE") == 0) {
            g_should_exit = 1;
        }
        if (g_should_exit) break;
        // Προτροπή για επόμενο μήνυμα
        printf("> ");
        fflush(stdout);
    }

    // Τερματισμός thread λήψης μηνυμάτων
    g_receiver_running = 0;
     // ειδοποιουμε τον receiver αν περιμενει 
    if (g_dialog_slot >= 0 && g_dialog_msgsems[g_dialog_slot]) sem_post(g_dialog_msgsems[g_dialog_slot]);
    pthread_join(rthr, NULL);

    // Αποχώρηση από διάλογο και καθαρισμός
    if (g_dialog && g_participant_slot >= 0) leave_dialog_cleanup(g_dialog_slot, g_participant_slot);

    // Κλείσιμο semaphores και shared memory
    if (g_global_sem) { sem_close(g_global_sem); g_global_sem = NULL; }
    // close per-dialog sems
    for (int i = 0; i < MAX_DIALOGS; ++i) {
        if (g_dialog_mutexes[i]) { sem_close(g_dialog_mutexes[i]); g_dialog_mutexes[i] = NULL; }
        if (g_dialog_msgsems[i]) { sem_close(g_dialog_msgsems[i]); g_dialog_msgsems[i] = NULL; }
    }

    // Αν ήταν ο τελευταίος διάλογος, αφαιρούμε shared resources
    int need_unlink = 0;
    if (sem_wait(g_global_sem) == 0) {
        if (g_shm->active_dialogs == 0) need_unlink = 1;
        sem_post(g_global_sem);
    }
    // Απελευθέρωση μνήμης και κλείσιμο shared memory
    munmap(g_shm, sizeof(shared_region_t));
    close(g_shm_fd);
    g_shm = NULL;

    // Αν χρειάζεται, αφαιρούμε και τα named semaphores και shared memory
    if (need_unlink) {
        shm_unlink(SHM_NAME);
        sem_unlink(SEM_GLOBAL_NAME);
    }

    printf("Exiting.\n");
    return 0;
}
